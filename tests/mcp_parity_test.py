#!/usr/bin/env python3
"""Behaviour the MCP tools must share with the Python server they replace.

    make process-test        # or BRIDGE_BIN=... python3 tests/mcp_parity_test.py

Runs the real binary over stdio against a stub bridge and a throwaway database.
Everything in here is made up.
"""

import base64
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
        self.extra = {}  # fields added to every reply
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.answer()

            def do_POST(self):
                self.answer()

            def answer(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                upload = "multipart" in (self.headers.get("Content-Type") or "")
                body = {} if upload or not raw else json.loads(raw)
                head = None
                if os.path.isfile(body.get("media_path") or ""):
                    with open(body["media_path"], "rb") as media:
                        head = media.read(200)
                outer.seen.append({"path": self.path, "body": body, "head": head, "method": self.command,
                                   "upload": raw if upload else b"", "auth": self.headers.get("Authorization")})
                reply = json.dumps(dict({"success": True, "ok": True, "message": "done"}, **outer.extra)).encode()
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


class Arguments(Server):
    def answer(self, name, arguments, **env):
        result = self.rpc("tools/call", {"name": name, "arguments": arguments}, **env)["result"]
        return result.get("isError", False), result["content"][0]["text"]

    def test_a_mistyped_value_fails_the_call_instead_of_widening_it(self):
        for limit in ("ten", 1.5, [1]):
            with self.subTest(limit=limit):
                failed, text = self.answer("list_messages", {"chat_jid": GROUP, "limit": limit})
                self.assertTrue(failed, text)
                self.assertTrue(text.startswith(
                    "Error executing tool list_messages: 1 validation error for list_messagesArguments\nlimit\n"), text)
                self.assertNotIn("IN-PERSON", text)

    def test_loose_types_are_converted_and_the_filter_kept(self):
        got = self.call("list_messages", {"chat_jid": GROUP, "limit": "5", "page": 0.0, "include_context": "no"})
        self.assertEqual([m["id"] for m in got], ["IN-GROUP"])

    def test_every_wrong_argument_is_named(self):
        failed, text = self.answer("list_chats", {"limit": "x", "include_last_message": "maybe"})
        self.assertTrue(failed)
        self.assertIn("2 validation errors for list_chatsArguments", text)
        self.assertIn("input_value='maybe', input_type=str", text)

    def test_a_missing_argument_is_named(self):
        failed, text = self.answer("send_message", {"recipient": GROUP})
        self.assertTrue(failed)
        self.assertIn("message\n  Field required [type=missing", text)
        self.assertEqual(self.stub.seen, [])


class Conversation(Server):
    """A run of messages in the group and one voice note."""

    def seed(self):
        super().seed()
        with sqlite3.connect(self.db) as db:
            db.executemany(
                "INSERT INTO messages (id, chat_jid, sender, content, timestamp, is_from_me, media_type)"
                " VALUES (?,?,?,?,?,0,?)", [
                    (f"C{n}", GROUP, PERSON, f"word{n}", f"2026-06-01 0{n}:30:00+00:00", None) for n in range(1, 8)
                ] + [("VOICE", PERSON_JID, PERSON, "", "2026-05-01 10:00:00+00:00", "audio")])
        db.close()



class Reading(Conversation):
    def ids(self, arguments, **env):
        return [m["id"] for m in self.call("list_messages", arguments, **env)]

    def test_matches_come_with_the_messages_around_them(self):
        self.assertEqual(self.ids({"query": "word4"}), ["C3", "C4", "C5"])
        self.assertEqual(self.ids({"query": "word4", "context_before": 2, "context_after": 0}), ["C3", "C2", "C4"])
        self.assertEqual(self.ids({"query": "word4", "include_context": False}), ["C4"])

    def test_a_date_that_is_not_one_is_an_error(self):
        reply = self.rpc("tools/call", {"name": "list_messages", "arguments": {"after": "last week"}})["result"]
        self.assertTrue(reply["isError"])
        self.assertEqual(reply["content"][0]["text"], "Error executing tool list_messages: Invalid date format for "
                         "'after': last week. Please use ISO-8601 format.")

    def test_a_time_without_a_zone_is_local_time(self):
        # 04:00 in London in June is 03:00 UTC.
        got = self.ids({"after": "2026-06-01T04:00:00", "include_context": False, "sort_by": "oldest"},
                       TZ="Europe/London")
        self.assertEqual(got[0], "C3")
        got = self.ids({"after": "2026-06-01T04:00:00Z", "include_context": False, "sort_by": "oldest"},
                       TZ="Europe/London")
        self.assertEqual(got[0], "C4")

    def test_typing_is_asked_of_the_bridge(self):
        typing = [{"chat_jid": GROUP, "sender": PERSON}]
        self.stub.extra = {"typing": typing}
        self.assertEqual(self.call("get_typing_state", {"chat_jid": GROUP}), {"success": True, "typing": typing})
        [asked] = self.stub.seen
        self.assertEqual((asked["method"], asked["path"]),
                         ("GET", "/api/typing?chat_jid=120363000000000001%40g.us"))

    def test_the_full_instructions_are_listed(self):
        tools = {t["name"]: t for t in self.rpc("tools/list", {})["result"]["tools"]}
        self.assertNotIn("mark_messages_read", tools)
        described = tools["list_messages"]["description"]
        for word in ("ISO-8601", "context_before", "include_context", "sender_display"):
            self.assertIn(word, described)


class MarkingRead(Server):
    def test_one_id_is_enough_under_either_name(self):
        for tool in ("mark_as_read", "mark_messages_read"):
            with self.subTest(tool):
                self.stub.seen.clear()
                answer = self.call(tool, {"chat_jid": PERSON_JID, "message_id": " IN-PERSON "})
                self.assertEqual(answer, {"success": True, "message": "done"})
                self.assertEqual(self.stub.seen[0]["body"], {"chat_jid": PERSON_JID, "message_ids": ["IN-PERSON"]})

    def test_what_the_bridge_would_reject_is_refused_first(self):
        cases = {
            "message_id or message_ids must be provided": {"chat_jid": PERSON_JID, "message_ids": ["  "]},
            "sender_jid must be provided for group read receipts": {"chat_jid": GROUP, "message_id": "IN-GROUP"},
        }
        for why, arguments in cases.items():
            self.assertEqual(self.call("mark_as_read", arguments), {"success": False, "message": why})
        self.assertEqual(self.stub.seen, [])


@unittest.skipUnless(FFMPEG, "ffmpeg is needed to render media")
class ViewingMedia(Server):
    def view(self, **arguments):
        return self.rpc("tools/call", {"name": "view_media", "arguments": dict(
            {"message_id": "IN-GROUP", "chat_jid": GROUP}, **arguments)})["result"]

    def test_the_picture_comes_back_shrunk(self):
        source = os.path.join(self.tmp, "photo.png")
        subprocess.run([FFMPEG, "-v", "error", "-f", "lavfi", "-i", "color=c=red:size=400x200", "-frames:v", "1",
                        source], check=True)
        self.stub.extra = {"path": source}
        [item] = self.view(max_dimension=100)["content"]
        self.assertEqual((item["type"], item["mimeType"]), ("image", "image/jpeg"))
        data = base64.b64decode(item["data"])
        self.assertEqual(data[:3], b"\xff\xd8\xff")
        out = self.file("out.jpg", data)
        shown = subprocess.run([FFMPEG, "-i", out], capture_output=True, text=True).stderr
        self.assertIn("100x50", shown)
        self.assertEqual(os.listdir(self.scratch), [])

    def test_audio_is_pointed_at_transcription(self):
        path = self.file("note.ogg", b"OggS")
        self.stub.extra = {"path": path}
        answer = json.loads(self.view()["content"][0]["text"])
        self.assertEqual((answer["success"], answer["file_path"]), (False, path))
        self.assertIn("Use transcribe_audio", answer["message"])


class Transcribing(Conversation):
    ARGUMENTS = {"message_id": "VOICE", "chat_jid": PERSON_JID}

    def stored(self):
        with sqlite3.connect(self.db) as db:
            [(content,)] = db.execute("SELECT content FROM messages WHERE id='VOICE'").fetchall()
        db.close()
        return content

    def test_an_endpoint_transcribes_once_and_the_words_are_kept(self):
        self.stub.extra = {"path": self.file("note.ogg", b"OggS voice"), "text": "  hello\n there "}
        env = {"WHATSAPP_TRANSCRIPTION_PROVIDER": "openai_compatible", "WHATSAPP_TRANSCRIPTION_MODEL": "made-up",
               "WHATSAPP_TRANSCRIPTION_API_KEY": "not-a-real-key",
               "WHATSAPP_TRANSCRIPTION_URL": f"http://127.0.0.1:{self.stub.server_address[1]}/transcribe"}
        words = "[transcript (openai_compatible made-up)] hello there"
        self.assertEqual(self.call("transcribe_audio", self.ARGUMENTS, **env),
                         {"success": True, "message": "Transcribed", "transcript": words})
        self.assertEqual(self.stored(), words)
        upload = self.stub.seen[-1]
        self.assertEqual(upload["auth"], "Bearer not-a-real-key")
        for part in (b'name="file"; filename="note.ogg"', b"OggS voice", b'name="model"', b"made-up", b"json"):
            self.assertIn(part, upload["upload"])
        self.stub.seen.clear()
        self.assertEqual(self.call("transcribe_audio", self.ARGUMENTS, **env),
                         {"success": True, "message": "Transcript already stored", "transcript": words})
        self.assertEqual(self.stub.seen, [])

    @unittest.skipUnless(FFMPEG, "ffmpeg is needed to decode voice notes")
    def test_whisper_runs_locally_by_default(self):
        source = os.path.join(self.tmp, "note.ogg")
        subprocess.run([FFMPEG, "-v", "error", "-f", "lavfi", "-i", "sine=duration=1", source], check=True)
        self.stub.extra = {"path": source}
        bin_dir = os.path.join(self.tmp, "bin")
        os.mkdir(bin_dir)
        with open(os.path.join(bin_dir, "whisper-cli"), "w") as fake:
            fake.write("#!/bin/sh\nprintf ' spoken\\n words\\n'\n")
        os.chmod(fake.name, 0o755)
        env = {"PATH": bin_dir + os.pathsep + self.env["PATH"], "WHISPER_MODEL": self.file("ggml-tiny.bin")}
        self.assertEqual(self.call("transcribe_audio", self.ARGUMENTS, **env)["transcript"],
                         "[transcript (whisper ggml-tiny)] spoken words")

    def test_it_says_what_is_missing(self):
        self.stub.extra = {"path": self.file("note.ogg", b"OggS")}
        answer = self.call("transcribe_audio", self.ARGUMENTS)
        self.assertEqual(answer["success"], False)
        self.assertTrue(answer["message"].startswith("Set WHISPER_MODEL to a whisper.cpp model file"), answer)
        self.assertEqual(self.stored(), "")


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    unittest.main(verbosity=2)
