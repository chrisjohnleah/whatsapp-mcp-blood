#!/usr/bin/env python3
"""WA_SEND_DISABLED and WHATSAPP_SEND_HOOK through the real binary, over stdio, against a stub bridge.

    make process-test        # or BRIDGE_BIN=... python3 tests/mcp_guards_test.py
"""

import atexit
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.environ.get("BRIDGE_BIN", os.path.join(REPO, ".blood", "bridge-test"))
GROUP = "120363000000000001@g.us"
ONE = ["440000000001"]
# send_file and send_audio_message refuse a path that is not a file.
MEDIA = tempfile.mkdtemp(prefix="wa-guards-media-")
atexit.register(shutil.rmtree, MEDIA, ignore_errors=True)
for _name in ("pic.jpg", "note.ogg"):
    with open(os.path.join(MEDIA, _name), "w") as _empty:
        pass

# Every tool that changes something on WhatsApp.
CHANGES = [
    ("send_message", {"recipient": GROUP, "message": "text"}),
    ("send_file", {"recipient": GROUP, "media_path": os.path.join(MEDIA, "pic.jpg")}),
    ("send_audio_message", {"recipient": GROUP, "media_path": os.path.join(MEDIA, "note.ogg")}),
    ("send_reaction", {"recipient": GROUP, "message_id": "IN1", "emoji": "+", "sender_jid": ONE[0]}),
    ("edit_message", {"chat_jid": GROUP, "message_id": "OWN1", "new_text": "new"}),
    ("delete_message", {"chat_jid": GROUP, "message_id": "OWN1"}),
    ("mark_as_read", {"chat_jid": GROUP, "message_id": "IN1", "sender_jid": ONE[0]}),
    ("create_group", {"name": "group", "participants": ONE}),
    ("set_group_name", {"group_jid": GROUP, "name": "name"}),
    ("update_group_participants", {"group_jid": GROUP, "action": "add", "participants": ONE}),
]
HOOKED = ("send_message", "send_file", "send_audio_message", "edit_message")

PASSING = 'printf \'{"allow":true,"message":"%s [hooked]"}\' "$3"'
BROKEN = {
    "exits 1": "exit 1",
    "is killed": "kill -9 $$",
    "is slow": "sleep 20\necho done",
    "refuses": 'echo \'{"allow":false,"reason":"no"}\'',
    "prints a torn reply": "echo '{\"allow\":'",
    "prints noise before refusing": 'echo warning\necho \'{"allow":false}\'',
    "says nothing": "exit 0",
    "answers no in text": 'echo \'{"allow":"false"}\'',
    "answers yes in text": 'echo \'{"allow":"true"}\'',
    "answers yes as a number": 'echo \'{"allow":1}\'',
    "answers null": 'echo \'{"allow":null}\'',
    "gives no answer to the question": 'echo \'{"message":"changed"}\'',
    "rewrites with something that is not text": 'echo \'{"allow":true,"message":7}\'',
}


class Stub(ThreadingHTTPServer):
    """Stands in for the bridge and records everything asked of it."""

    daemon_threads = True

    def __init__(self):
        self.seen = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.answer()

            def do_POST(self):
                self.answer()

            def answer(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                outer.seen.append((self.path, body.decode()))
                reply = b'{"success":true,"ok":true,"message":"done"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)

            def log_message(self, *args):
                pass

        super().__init__(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()


class Guards(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wa-guards-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        os.makedirs(os.path.join(self.tmp, "store"))
        self.stub = Stub()
        self.addCleanup(self.stub.server_close)
        self.addCleanup(self.stub.shutdown)
        port = self.stub.server_address[1]
        self.assertNotIn(port, (8765, 8766))
        # Built from scratch: nothing of this shell's reaches the child, and it only knows the stub.
        self.env = {
            "PATH": "/usr/bin:/bin",
            "HOME": self.tmp,
            "WHATSAPP_API_URL": f"http://127.0.0.1:{port}/api",
            "WHATSAPP_DB_PATH": os.path.join(self.tmp, "store", "messages.db"),
            "WHATSMEOW_DB_PATH": os.path.join(self.tmp, "store", "whatsapp.db"),
            "WHATSAPP_BRIDGE_TOKEN": "test-token-not-a-secret-0123456789",
        }
        self.run_bin(["serve", "--offline"], "", {"WA_SEND_DISABLED": "1"})  # makes the database
        db = sqlite3.connect(self.env["WHATSAPP_DB_PATH"])
        with db:  # edits and deletes need a message of ours to act on
            db.execute("INSERT INTO chats (jid, name) VALUES (?, 'group')", (GROUP,))
            db.execute("INSERT INTO messages (id, chat_jid, sender, content, timestamp, is_from_me) "
                       "VALUES ('OWN1', ?, 'me', 'old', '2026-01-01 10:00:00+00:00', 1)", (GROUP,))
        db.close()

    def run_bin(self, args, stdin, env):
        return subprocess.run([BIN, *args], cwd=self.tmp, env=dict(self.env, **env), input=stdin,
                              capture_output=True, text=True, timeout=60)

    def call(self, calls, args=("mcp",), **env):
        lines = "".join(
            json.dumps({"jsonrpc": "2.0", "id": i, "method": "tools/call",
                        "params": {"name": name, "arguments": arguments}}) + "\n"
            for i, (name, arguments) in enumerate(calls))
        done = self.run_bin(list(args), lines, env)
        replies = [json.loads(line) for line in done.stdout.splitlines() if line.startswith("{")]
        self.assertEqual(len(replies), len(calls), done.stdout + done.stderr)
        return [json.dumps(reply) for reply in replies]

    def hook(self, script, mode=0o755):
        path = os.path.join(self.tmp, f"hook{len(os.listdir(self.tmp))}.sh")
        with open(path, "w") as f:
            f.write("#!/bin/sh\n" + script + "\n")
        os.chmod(path, mode)
        return path

    def assert_all(self, replies, expected):
        for (name, _), reply in zip(CHANGES, replies):
            self.assertIn(expected, reply, name)

    def test_send_disabled_lets_nothing_reach_the_bridge(self):
        replies = self.call(CHANGES, WA_SEND_DISABLED="1", WA_ALLOW_OWN_MESSAGE_CHANGES="1",
                            WHATSAPP_SEND_HOOK=self.hook(PASSING))
        self.assertEqual(self.stub.seen, [])
        self.assert_all(replies, "WA_SEND_DISABLED")

    def test_the_same_calls_arrive_when_sending_is_allowed(self):
        self.call(CHANGES, WA_ALLOW_OWN_MESSAGE_CHANGES="1", WHATSAPP_SEND_HOOK=self.hook(PASSING))
        self.assertEqual(len(self.stub.seen), len(CHANGES), self.stub.seen)
        path, body = self.stub.seen[0]
        self.assertEqual((path, json.loads(body)["message"]), ("/api/send", "text [hooked]"))

    def test_a_hook_that_cannot_answer_blocks_the_send(self):
        hooks = {name: self.hook(script) for name, script in BROKEN.items()}
        hooks["is missing"] = os.path.join(self.tmp, "no-such-hook")
        hooks["is not executable"] = self.hook(PASSING, 0o644)
        for name, path in hooks.items():
            with self.subTest(name):
                [reply] = self.call(CHANGES[:1], WHATSAPP_SEND_HOOK=path)
                self.assertIn("outbound blocked", reply)
                self.assertEqual(self.stub.seen, [])
        hooked = [c for c in CHANGES if c[0] in HOOKED]
        replies = self.call(hooked, WA_ALLOW_OWN_MESSAGE_CHANGES="1", WHATSAPP_SEND_HOOK=hooks["is missing"])
        for reply in replies:
            self.assertIn("outbound blocked", reply)
        self.assertEqual(self.stub.seen, [])

    def test_own_message_changes_need_their_switch(self):
        own = [c for c in CHANGES if c[0] in ("edit_message", "delete_message")]
        self.call(own)
        self.assertEqual(self.stub.seen, [])

    def test_serve_mode_reads_the_same_switches(self):
        serve = ("serve", "--offline")
        replies = self.call(CHANGES, serve, WA_SEND_DISABLED="1", WA_ALLOW_OWN_MESSAGE_CHANGES="1")
        self.assert_all(replies, "WA_SEND_DISABLED")
        [sent] = self.call(CHANGES[:1], serve, WHATSAPP_SEND_HOOK=self.hook(PASSING))
        self.assertIn("Message sent", sent)
        [blocked] = self.call(CHANGES[:1], serve, WHATSAPP_SEND_HOOK=self.hook("exit 1"))
        self.assertIn("outbound blocked", blocked)
        edit = [c for c in CHANGES if c[0] == "edit_message"]
        [allowed] = self.call(edit, serve, WA_ALLOW_OWN_MESSAGE_CHANGES="1")
        [refused] = self.call(edit, serve)
        self.assertNotEqual(allowed, refused)

    def test_serve_mode_saves_what_it_sends(self):
        [sent] = self.call(CHANGES[:1], ("serve", "--offline"))
        self.assertIn("Message sent", sent)
        db = sqlite3.connect(self.env["WHATSAPP_DB_PATH"])
        self.addCleanup(db.close)
        rows = db.execute("SELECT chat_jid, content, is_from_me FROM messages WHERE id != 'OWN1'").fetchall()
        self.assertEqual(rows, [(GROUP, "text", 1)])

    def test_serve_mode_saves_an_edit_and_a_delete(self):
        # The offline engine sends no time back, so only the change itself is looked for.
        for tool, arguments, query in [
            ("edit_message", {"chat_jid": GROUP, "message_id": "OWN1", "new_text": "new"},
             "content = 'new' AND edited_at IS NOT NULL"),
            ("delete_message", {"chat_jid": GROUP, "message_id": "OWN1"}, "deleted_at IS NOT NULL"),
        ]:
            self.call([(tool, arguments)], ("serve", "--offline"), WA_ALLOW_OWN_MESSAGE_CHANGES="1")
            db = sqlite3.connect(self.env["WHATSAPP_DB_PATH"])
            found = db.execute(f"SELECT 1 FROM messages WHERE id = 'OWN1' AND {query}").fetchall()
            db.close()
            self.assertEqual(found, [(1,)], tool)

    def test_serve_mode_sends_into_a_disappearing_chat_with_its_timer(self):
        with sqlite3.connect(self.env["WHATSAPP_DB_PATH"]) as db:
            db.execute("UPDATE chats SET ephemeral_expiration = 86400 WHERE jid = ?", (GROUP,))
        db.close()
        log = os.path.join(self.tmp, "sends.jsonl")
        self.call(CHANGES[:1], ("serve", "--offline"), WA_MOCK_SEND_LOG=log)
        with open(log) as f:
            self.assertIn('"ephemeral_expiration":86400', f.read())

    def test_serve_mode_fills_a_file_replys_quote(self):
        db = sqlite3.connect(self.env["WHATSAPP_DB_PATH"])
        self.addCleanup(db.close)
        with db:
            db.execute("INSERT INTO messages (id, chat_jid, sender, content, timestamp, is_from_me) "
                       "VALUES ('IN1', ?, ?, 'their words', '2026-12-25 10:00:00+00:00', 0)", (GROUP, ONE[0]))
        log = os.path.join(self.tmp, "sends.jsonl")
        # A file must exist to be sent, so the one made above is used.
        reply = {"recipient": GROUP, "media_path": os.path.join(MEDIA, "pic.jpg"), "quoted_message_id": "IN1"}
        self.call([("send_file", reply)], ("serve", "--offline"), WA_MOCK_SEND_LOG=log)
        with open(log) as f:
            self.assertEqual(json.loads(f.read())["quoted_content"], "their words")


if __name__ == "__main__":
    unittest.main(verbosity=2)
