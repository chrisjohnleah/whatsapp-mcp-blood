#!/usr/bin/env python3
"""Behaviour the MCP tools must share with the Python server they replace.

    make process-test        # or BRIDGE_BIN=... python3 tests/mcp_parity_test.py

Runs the real binary over stdio against a stub bridge and a throwaway database.
Everything in here is made up.
"""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.environ.get("BRIDGE_BIN", os.path.join(REPO, ".blood", "bridge-test"))
FFMPEG = shutil.which("ffmpeg")

GROUP = "120363000000000001@g.us"
PERSON = "440000000001"
PERSON_JID = PERSON + "@s.whatsapp.net"


class Stub(ThreadingHTTPServer):
    """Stands in for the bridge. Records each request, and what the media file
    it was handed looked like while the request was open."""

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
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                body = json.loads(raw) if raw else {}
                head = None
                if os.path.isfile(body.get("media_path") or ""):
                    with open(body["media_path"], "rb") as media:
                        head = media.read(200)
                outer.seen.append({"path": self.path, "body": body, "head": head})
                reply = json.dumps({"success": True, "ok": True, "message": "done"}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)

            def log_message(self, *args):
                pass

        super().__init__(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()


class Server(unittest.TestCase):
    """One throwaway home, database and stub bridge per test."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wa-parity-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.scratch = os.path.join(self.tmp, "tmpdir")
        os.makedirs(os.path.join(self.tmp, "store"))
        os.makedirs(self.scratch)
        self.stub = Stub()
        self.addCleanup(self.stub.server_close)
        self.addCleanup(self.stub.shutdown)
        port = self.stub.server_address[1]
        self.assertNotIn(port, (8765, 8766))
        self.db = os.path.join(self.tmp, "store", "messages.db")
        path = "/usr/bin:/bin" + (os.pathsep + os.path.dirname(FFMPEG) if FFMPEG else "")
        # Built from scratch: nothing of this shell's reaches the child.
        self.env = {
            "PATH": path,
            "HOME": self.tmp,
            "TMPDIR": self.scratch,
            "WHATSAPP_API_URL": f"http://127.0.0.1:{port}/api",
            "WHATSAPP_DB_PATH": self.db,
            "WHATSMEOW_DB_PATH": os.path.join(self.tmp, "store", "whatsapp.db"),
            "WHATSAPP_BRIDGE_TOKEN": "test-token-not-a-secret-0123456789",
        }
        self.run_bin(["serve", "--offline"], "", {"WA_SEND_DISABLED": "1"})  # makes the database
        self.seed()

    def seed(self):
        with sqlite3.connect(self.db) as db:
            db.executemany("INSERT INTO chats (jid, name, last_message_time) VALUES (?,?,?)", [
                (GROUP, "Test group", "2026-01-02 10:00:00+00:00"),
                (PERSON_JID, "Test person", "2026-01-01 10:00:00+00:00"),
            ])
            db.executemany(
                "INSERT INTO messages (id, chat_jid, sender, content, timestamp, is_from_me) VALUES (?,?,?,?,?,?)", [
                    ("IN-GROUP", GROUP, PERSON, "in the group", "2026-01-02 10:00:00+00:00", 0),
                    ("IN-PERSON", PERSON_JID, PERSON, "in the direct chat", "2026-01-01 10:00:00+00:00", 0),
                ])
        db.close()

    def run_bin(self, args, stdin, env):
        return subprocess.run([BIN, *args], cwd=self.tmp, env=dict(self.env, **env), input=stdin,
                              capture_output=True, text=True, timeout=120)

    def rpc(self, method, params, **env):
        line = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}) + "\n"
        done = self.run_bin(["mcp"], line, env)
        replies = [json.loads(text) for text in done.stdout.splitlines() if text.startswith("{")]
        self.assertEqual(len(replies), 1, done.stdout + done.stderr)
        return replies[0]

    def call(self, name, arguments, **env):
        """The tool's JSON answer."""
        reply = self.rpc("tools/call", {"name": name, "arguments": arguments}, **env)
        return json.loads(reply["result"]["content"][0]["text"])

    def file(self, name, data=b""):
        path = os.path.join(self.tmp, name)
        with open(path, "wb") as out:
            out.write(data)
        return path


class QuotedIds(Server):
    def senders(self):
        return [
            ("send_message", {"message": "text"}),
            ("send_file", {"media_path": self.file("a.jpg", b"x")}),
            ("send_audio_message", {"media_path": self.file("a.ogg", b"x")}),
        ]

    def test_a_quoted_id_must_exist_in_that_chat(self):
        refused = {
            "MSG-p01": "fixture quoted id MSG-p01",
            "NOPE": f"quoted id NOPE not in chat {GROUP}",
            "IN-PERSON": f"quoted id IN-PERSON not in chat {GROUP}",  # real, other chat
        }
        for tool, arguments in self.senders():
            for quoted, why in refused.items():
                with self.subTest(tool=tool, quoted=quoted):
                    answer = self.call(tool, dict(arguments, recipient=GROUP, quoted_message_id=quoted))
                    self.assertEqual(answer, {"success": False, "message": f"outbound blocked: {why}"})
                    self.assertEqual(self.stub.seen, [])

    def test_a_real_quoted_id_is_sent(self):
        for tool, arguments in self.senders():
            for recipient, quoted in ((GROUP, "IN-GROUP"), (PERSON, "IN-PERSON")):
                with self.subTest(tool=tool, recipient=recipient):
                    self.stub.seen.clear()
                    answer = self.call(tool, dict(arguments, recipient=recipient, quoted_message_id=quoted))
                    self.assertTrue(answer["success"], answer)
                    self.assertEqual(self.stub.seen[0]["body"]["quoted_message_id"], quoted)

    def test_a_missing_file_is_refused(self):
        for tool in ("send_file", "send_audio_message"):
            answer = self.call(tool, {"recipient": GROUP, "media_path": "/nowhere/x.ogg"})
            self.assertEqual(answer, {"success": False, "message": "Media file not found: /nowhere/x.ogg"})
        self.assertEqual(self.stub.seen, [])


# Refuses anything that says PROMISE, and logs what it was asked.
GUARD = """
import sys
args = dict(zip(sys.argv[2::2], sys.argv[3::2]))
assert sys.argv[1] == "--workers-live", sys.argv
with open(__file__ + ".log", "a") as log:
    log.write(args["--recipient"] + "|" + args["--message"] + "\\n")
if "PROMISE" in args["--message"]:
    print("first line", file=sys.stderr)
    print("no live promises", file=sys.stderr)
    sys.exit(int(__file__.rsplit("-", 1)[1].split(".")[0]))
"""


class OutboundGuard(Server):
    """The guard runs with no send hook set, as on the personal line."""

    def guarded(self):
        return [
            ("send_message", {"recipient": GROUP, "message": "PROMISE"}),
            ("send_file", {"recipient": GROUP, "media_path": self.file("a.jpg", b"x"), "caption": "PROMISE"}),
            ("edit_message", {"chat_jid": GROUP, "message_id": "IN-GROUP", "new_text": "PROMISE"}),
        ]

    def env_for(self, exit_code):
        return {"HW_OUTBOUND_GUARD": self.file(f"guard-{exit_code}.py", GUARD.encode()),
                "WA_ALLOW_OWN_MESSAGE_CHANGES": "1"}

    def test_exit_3_refuses_with_the_last_stderr_line(self):
        env = self.env_for(3)
        for tool, arguments in self.guarded():
            with self.subTest(tool):
                answer = self.call(tool, arguments, **env)
                self.assertEqual(answer, {"success": False, "message": "outbound blocked: no live promises"})
                self.assertEqual(self.stub.seen, [])
        with open(env["HW_OUTBOUND_GUARD"] + ".log") as log:
            self.assertEqual(log.read().splitlines(), [f"{GROUP}|PROMISE"] * 3)

    def test_the_default_script_under_home_is_used(self):
        folder = os.path.join(self.tmp, ".config", "whatsapp-mcp")
        os.makedirs(folder)
        script = shutil.copy(self.env_for(3)["HW_OUTBOUND_GUARD"], os.path.join(folder, "outbound-guard.py"))
        self.call("send_message", {"recipient": GROUP, "message": "hello"})
        with open(script + ".log") as log:
            self.assertEqual(log.read(), f"{GROUP}|hello\n")

    def test_anything_else_allows_the_send_unchanged(self):
        cases = {
            "another exit code": self.env_for(1),
            "no such script": {"HW_OUTBOUND_GUARD": os.path.join(self.tmp, "absent.py")},
            "switched off": {"HW_OUTBOUND_GUARD": ""},
        }
        for name, env in cases.items():
            with self.subTest(name):
                self.stub.seen.clear()
                self.assertTrue(self.call("send_message", {"recipient": GROUP, "message": "PROMISE"}, **env)["success"])
                self.assertEqual(self.stub.seen[0]["body"]["message"], "PROMISE")  # no sign-off added

    def test_a_file_without_a_caption_is_not_guarded(self):
        env = self.env_for(3)
        self.assertTrue(self.call("send_file", {"recipient": GROUP, "media_path": self.file("b.jpg", b"x")},
                                  **env)["success"])
        self.assertFalse(os.path.exists(env["HW_OUTBOUND_GUARD"] + ".log"))


@unittest.skipUnless(FFMPEG, "ffmpeg is needed for voice notes")
class VoiceNotes(Server):
    def tone(self, name):
        path = os.path.join(self.tmp, name)
        subprocess.run([FFMPEG, "-v", "error", "-f", "lavfi", "-i", "sine=duration=1", path], check=True)
        return path

    def test_other_formats_are_converted_and_the_temporary_file_removed(self):
        for name in ("note.mp3", "note.m4a", "note.wav"):
            with self.subTest(name):
                self.stub.seen.clear()
                source = self.tone(name)
                answer = self.call("send_audio_message", {"recipient": GROUP, "media_path": source})
                self.assertTrue(answer["success"], answer)
                [sent] = self.stub.seen
                path = sent["body"]["media_path"]
                self.assertTrue(path.endswith(".ogg"), path)
                self.assertEqual(sent["head"][:4], b"OggS")
                self.assertIn(b"OpusHead", sent["head"])
                self.assertFalse(os.path.exists(path), "temporary file left behind")
                self.assertEqual(os.listdir(self.scratch), [])
                self.assertTrue(os.path.exists(source))

    def test_an_ogg_is_sent_as_it_is(self):
        source = self.file("note.ogg", b"OggS")
        self.call("send_audio_message", {"recipient": GROUP, "media_path": source})
        self.assertEqual(self.stub.seen[0]["body"]["media_path"], source)
        self.assertTrue(os.path.exists(source))

    def test_a_file_that_cannot_be_converted_is_not_sent(self):
        answer = self.call("send_audio_message",
                           {"recipient": GROUP, "media_path": self.file("bad.mp3", b"not audio")})
        self.assertFalse(answer["success"])
        self.assertTrue(answer["message"].startswith(
            "Error converting file to opus ogg. You likely need to install ffmpeg: Failed to convert audio."), answer)
        self.assertEqual(self.stub.seen, [])
        self.assertEqual(os.listdir(self.scratch), [])


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    unittest.main(verbosity=2)
