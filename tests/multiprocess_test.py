#!/usr/bin/env python3
"""Real processes against the real binary, always `bridge --offline`: no WhatsApp anywhere.

    make process-test        # or BRIDGE_BIN=... python3 tests/multiprocess_test.py

The database lock is held by a separate process using real SQLite. Every path, port and
token is a throwaway one, and the environment is built from scratch.
"""
import base64
import contextlib
import fcntl
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.environ.get("BRIDGE_BIN", os.path.join(REPO, ".blood", "bridge-test"))
CHAT = "120363000000000001@g.us"
TOKEN = "test-token-not-a-secret-0123456789"

LOCKER = """
import sqlite3, sys, time
db = sqlite3.connect(sys.argv[1], isolation_level=None, timeout=30)
if sys.argv[3] == "exclusive":
    db.execute("PRAGMA locking_mode=EXCLUSIVE")
    db.execute("BEGIN EXCLUSIVE")
else:
    db.execute("BEGIN IMMEDIATE")
print("locked", flush=True)
time.sleep(float(sys.argv[2]))
db.execute("COMMIT")
"""

ONLY_IN_WAL = """
import os, sqlite3, sys
db = sqlite3.connect(sys.argv[1], isolation_level=None)
db.execute("PRAGMA wal_autocheckpoint=0")
db.execute("BEGIN")
db.execute("INSERT OR IGNORE INTO chats (jid) VALUES (?)", (sys.argv[2],))
db.executemany("INSERT INTO messages (id, chat_jid, content) VALUES (?, ?, 'kept')",
               [(f"W{i}", sys.argv[2]) for i in range(3031)])
db.execute("COMMIT")
os._exit(0)
"""


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def message(msg_id, content, **extra):
    return dict(type="message", id=msg_id, chat_jid=CHAT, sender="440000000001",
                content=content, timestamp="2026-12-25T10:00:00Z", is_from_me=False, **extra)


class Hooks(ThreadingHTTPServer):
    def __init__(self, hang=False):
        self.seen = []
        self.auth = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                outer.auth.append(self.headers.get("Authorization"))
                outer.seen.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                if hang:
                    time.sleep(60)  # takes the webhook and never answers
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        super().__init__(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()


class Base(unittest.TestCase):
    delay_ms = 0
    hang_hooks = False

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wa-mp-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.db = os.path.join(self.tmp, "store", "messages.db")
        self.events = os.path.join(self.tmp, "events")
        self.sends = os.path.join(self.tmp, "sends.jsonl")
        self.log = os.path.join(self.tmp, "bridge.log")
        os.makedirs(os.path.dirname(self.db))
        os.makedirs(self.events)
        self.hooks = Hooks(self.hang_hooks)
        self.addCleanup(self.hooks.server_close)
        self.addCleanup(self.hooks.shutdown)
        self.port = free_port()
        self.assertNotIn(self.port, (8765, 8766))
        self.env = {
            "PATH": "/usr/bin:/bin",
            "HOME": self.tmp,
            "WA_SEND_DISABLED": "1",
            "WHATSAPP_DB_PATH": self.db,
            "WHATSMEOW_DB_PATH": os.path.join(self.tmp, "store", "whatsapp.db"),
            "WHATSAPP_BRIDGE_PORT": str(self.port),
            "WHATSAPP_BRIDGE_TOKEN": TOKEN,
            "WHATSAPP_API_URL": f"http://127.0.0.1:{self.port}/api",
            "WEBHOOK_URL": f"http://127.0.0.1:{self.hooks.server_address[1]}/hook",
            "WA_MOCK_EVENTS_DIR": self.events,
            "WA_MOCK_SEND_LOG": self.sends,
            "WA_MOCK_DELAY_MS": str(self.delay_ms),
        }
        self.proc = None
        self.emitted = 0

    # ---- bridge ----
    def start(self, wait=True):
        with open(self.log, "ab") as log:
            self.proc = subprocess.Popen([BIN, "bridge", "--offline"], cwd=self.tmp, env=self.env,
                                         stdout=log, stderr=log)
        self.addCleanup(self.stop)
        if wait:
            self.wait_healthy()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()

    def wait_healthy(self, seconds=40):
        end = time.time() + seconds
        while time.time() < end:
            self.assertIsNone(self.proc.poll(), "bridge exited:\n" + self.logs())
            try:
                self.api("GET", "/health", timeout=1)
                self.assertIn("(offline mock)", self.logs())
                return
            except OSError:
                time.sleep(0.1)
        self.fail("bridge never became healthy:\n" + self.logs())

    def read(self, path):
        with open(path, errors="replace") as f:
            return f.read()

    def logs(self):
        return self.read(self.log)

    def api(self, method, path, body=None, timeout=60):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api{path}", method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read())

    # ---- events ----
    def emit(self, event):
        self.emitted += 1
        name = os.path.join(self.events, f"{self.emitted:06d}")
        with open(name + ".tmp", "w") as f:
            json.dump(event, f)
        os.rename(name + ".tmp", name + ".json")

    def waiting_events(self):
        return len(os.listdir(self.events))

    def until(self, cond, seconds, what):
        end = time.time() + seconds
        while time.time() < end:
            if cond():
                return
            time.sleep(0.1)
        self.fail(f"timed out waiting for {what}:\n{self.logs()}")

    # ---- database, read and locked from outside ----
    def rows(self, sql, *args):
        db = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True, timeout=10)
        try:
            return db.execute(sql, args).fetchall()
        finally:
            db.close()

    def lock(self, seconds, mode="immediate"):
        p = subprocess.Popen([sys.executable, "-I", "-c", LOCKER, self.db, str(seconds), mode],
                             stdout=subprocess.PIPE, text=True)
        self.addCleanup(p.stdout.close)
        self.addCleanup(p.wait)
        self.addCleanup(p.kill)
        self.assertEqual(p.stdout.readline().strip(), "locked")
        return p

    def hook_count(self):
        return Counter(h.get("messageId") for h in self.hooks.seen if h.get("messageId"))


class LockedDatabase(Base):
    def run_locked(self, seconds):
        self.start()
        self.emit(message("BEFORE", "before the lock"))
        self.until(lambda: self.rows("SELECT 1 FROM messages WHERE id='BEFORE'"), 10, "first message")

        lock = self.lock(seconds)
        started = time.time()
        ids = [f"M{i:03d}" for i in range(40)]
        for i in ids:
            self.emit(message(i, f"text {i}"))
        self.emit(dict(message("E1", ""), is_edit=True, edit_target_id="M001", edit_text="edited",
                       timestamp="2026-12-25T10:01:00Z"))
        self.emit(dict(message("R1", ""), is_revoke=True, revoke_target_id="M002",
                       timestamp="2026-12-25T10:02:00Z"))
        self.emit(dict(type="receipt", chat_jid=CHAT, sender="440000000001", receipt_type="read",
                       message_ids=["BEFORE"], timestamp="2026-12-25T10:03:00Z", is_self_read=False))

        if seconds > 5:
            # The engine's queue is bounded: it must keep being drained while the lock is held,
            # and the webhooks must not wait for the database.
            self.until(lambda: self.waiting_events() == 0 and all(self.hook_count()[i] for i in ids),
                       seconds - 1 - (time.time() - started), "events drained and forwarded while locked")
            self.assertIsNone(lock.poll(), "the lock was released too early to prove anything")
        lock.wait()

        def all_saved():
            return (len(self.rows("SELECT 1 FROM messages WHERE id LIKE 'M%'")) == 40
                    and self.rows("SELECT 1 FROM receipts WHERE message_id='BEFORE'")
                    and self.rows("SELECT 1 FROM messages WHERE id='M002' AND deleted_at IS NOT NULL")
                    and not os.path.exists(self.db + ".pending"))

        self.until(all_saved, 15, "every event saved after the lock")
        saved = dict(self.rows("SELECT id, content FROM messages WHERE id LIKE 'M%'"))
        self.assertEqual(saved, {i: ("edited" if i == "M001" else f"text {i}") for i in ids})
        self.assertFalse(os.path.exists(self.db + ".failed"))
        self.until(lambda: all(self.hook_count()[i] for i in ids), 5, "webhooks")
        self.assertEqual({i: self.hook_count()[i] for i in ids}, dict.fromkeys(ids, 1))

    def test_locked_1s(self):
        self.run_locked(1)

    def test_locked_4s(self):
        self.run_locked(4)
        self.assertNotIn("holding events", self.logs(), "a 4s lock is inside the busy timeout")

    def test_locked_10s(self):
        self.run_locked(10)
        self.assertIn("holding events", self.logs())

    def test_held_events_survive_a_restart(self):
        self.start()
        lock = self.lock(60)
        for i in range(5):
            self.emit(message(f"K{i}", "kept"))
        self.until(lambda: os.path.exists(self.db + ".pending")
                   and self.read(self.db + ".pending").count('"K') == 5, 12, "events on disk")
        self.assertEqual(os.stat(self.db + ".pending").st_mode & 0o777, 0o600)
        self.stop()  # SIGKILL, as hard as a restart gets
        lock.kill()
        lock.wait()
        self.start()
        self.until(lambda: len(self.rows("SELECT 1 FROM messages WHERE id LIKE 'K%'")) == 5, 10, "replay")
        self.until(lambda: not os.path.exists(self.db + ".pending"), 5, "pending file removed")

    def start_under_lock(self, mode):
        self.start()
        self.stop()
        lock = self.lock(10, mode)
        began = time.time()
        self.start(wait=False)
        self.wait_healthy()
        self.assertGreater(time.time() - began, 8, "started without waiting for the lock?")
        lock.wait()
        # An exclusive locker can leave bsqlite's first connection answering "i/o error"; the
        # bridge reopens it, so allow for that.
        self.emit(message("AFTER", "after start-up"))
        self.until(lambda: self.rows("SELECT 1 FROM messages WHERE id='AFTER'"), 30, "message")
        self.assertFalse(os.path.exists(self.db + ".failed"))

    def test_health_does_not_wait_for_the_database(self):
        self.start()
        self.lock(10)
        self.emit(message("HELD", "x"))
        self.until(lambda: self.waiting_events() == 0, 5, "the event taken from the engine")
        time.sleep(0.3)  # its save is now waiting for the database, holding the store
        began = time.time()
        self.assertEqual(self.api("GET", "/health", timeout=20)[0], 200)
        took = time.time() - began
        self.assertFalse(os.path.exists(self.db + ".pending"), "the save had already given up")
        self.assertLess(took, 1.0, "health waited behind the store")

    def test_start_up_waits_for_a_writer(self):
        self.start_under_lock("immediate")

    def test_start_up_waits_for_an_exclusive_lock(self):
        self.start_under_lock("exclusive")

    def test_sent_message_is_saved_and_reported_sent(self):
        self.start()
        lock = self.lock(10)
        status, body = self.api("POST", "/send", {"recipient": CHAT, "message": "sent while locked"}, timeout=20)
        self.assertEqual((status, body["success"]), (200, True))
        self.assertIsNone(lock.poll(), "the reply should not wait for the whole lock")
        lock.wait()
        sql = "SELECT content, is_from_me FROM messages WHERE id=?"
        self.until(lambda: self.rows(sql, body["id"]), 15, "sent row")
        self.assertEqual(self.rows(sql, body["id"]), [("sent while locked", 1)])
        self.assertEqual(self.read(self.sends).count("sent while locked"), 1)


class SlowSend(Base):
    delay_ms = 4000

    def send(self, marker):
        return self.api("POST", "/send", {"recipient": CHAT, "message": marker}, timeout=60)

    def test_parallel_requests_during_a_slow_send(self):
        self.start()
        self.emit(message("IN0", "inbound"))
        with ThreadPoolExecutor(16) as pool:
            began = time.time()
            first = pool.submit(self.send, "marker-00")
            time.sleep(0.5)
            for path in ("/health", "/connection", "/typing", f"/messages?chat_jid={CHAT}"):
                t = time.time()
                self.assertEqual(self.api("GET", path, timeout=30)[0], 200)
                self.assertLess(time.time() - t, 1.5, f"{path} waited behind the send")
            rest = [pool.submit(self.send, f"marker-{i:02d}") for i in range(1, 8)]
            for i in range(20):
                self.emit(message(f"IN{i + 1}", "inbound"))
            results = [f.result() for f in [first, *rest]]
            took = time.time() - began
        self.assertLess(took, 12, "sends ran one at a time")
        self.assertEqual([(s, b["success"]) for s, b in results], [(200, True)] * 8)
        sends = Counter(json.loads(line)["message"] for line in self.read(self.sends).splitlines() if line.strip())
        self.assertEqual(sends, Counter(f"marker-{i:02d}" for i in range(8)))
        sent = Counter(r[0] for r in self.rows("SELECT content FROM messages WHERE is_from_me=1"))
        self.assertEqual(sent, sends)
        self.until(lambda: len(self.rows("SELECT 1 FROM messages WHERE is_from_me=0")) == 21, 10, "inbound")


class VerySlowDownload(Base):
    """The MCP client used to give up at 30s although the bridge carried on, so callers resent.
    `download_media` takes the same client path as `send_message`, which WA_SEND_DISABLED blocks here."""
    delay_ms = 33_000

    def test_mcp_client_waits_for_the_real_answer(self):
        self.start()
        self.emit(message("PIC", "", media_type="image", filename="p.jpg", url="https://example.invalid/p"))
        self.until(lambda: self.rows("SELECT 1 FROM messages WHERE id='PIC'"), 10, "media row")
        call = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "download_media", "arguments": {"message_id": "PIC", "chat_jid": CHAT}}}
        out = subprocess.run([BIN, "mcp"], cwd=self.tmp, env=self.env, input=json.dumps(call) + "\n",
                             capture_output=True, text=True, timeout=90).stdout
        result = json.loads(out.splitlines()[0])["result"]
        self.assertFalse(result.get("isError"), out)
        self.assertIn("/tmp/wa/photo.jpg", result["content"][0]["text"])


class OneBridge(Base):
    """A second bridge on the same session would knock the first off WhatsApp."""

    def refused(self, **env):
        out = subprocess.run([BIN, "bridge", "--offline"], cwd=self.tmp, env=dict(self.env, **env),
                             capture_output=True, text=True, timeout=20)
        self.assertNotEqual(out.returncode, 0, out.stderr)
        self.assertNotIn("engine started", out.stderr)
        return out.stderr

    def test_a_second_bridge_on_the_same_store_stops_before_connecting(self):
        self.start()
        self.assertIn("another bridge", self.refused(WHATSAPP_BRIDGE_PORT=str(free_port())))
        self.api("GET", "/health")

    def test_serve_is_refused_too(self):
        self.start()
        out = subprocess.run([BIN, "serve", "--offline"], cwd=self.tmp, env=dict(self.env, WHATSAPP_BRIDGE_PORT=str(free_port())),
                             stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
        self.assertNotEqual(out.returncode, 0, out.stderr)
        self.assertIn("another bridge", out.stderr)

    def test_the_go_bridges_lock_is_honoured(self):
        with open(os.path.join(self.tmp, "store", ".bridge.lock"), "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.assertIn("another bridge", self.refused())

    def test_a_taken_port_stops_it_before_connecting(self):
        with socket.socket() as holder:
            holder.bind(("127.0.0.1", self.port))
            holder.listen()
            self.assertIn("is in use", self.refused())


class Webhooks(Base):
    def test_only_what_the_go_bridge_forwarded_is_posted(self):
        self.env["FORWARD_SELF"] = "false"
        self.start()
        link = dict(url="https://example.invalid/f")
        ours = message("OURS", "from us")
        ours["is_from_me"] = True
        self.emit(ours)
        status = message("STATUS", "a status post")
        status["chat_jid"] = "status@broadcast"
        self.emit(status)
        self.emit(message("DOC", "", media_type="document", filename="a.pdf", **link))
        self.emit(message("NOTARGET", "", is_reaction=True, reaction_emoji="x", reaction_target_id=""))
        self.emit(message("REPLY", "yes", quoted_message_id="OURS"))
        self.until(lambda: any(h.get("messageId") == "REPLY" for h in self.hooks.seen), 20, "the reply's webhook")
        self.assertEqual([h.get("messageId") for h in self.hooks.seen], ["REPLY"])
        self.assertIs(self.hooks.seen[0].get("quotedIsFromMe"), True)


class Parity(Base):
    def test_a_wrong_port_stops_the_bridge(self):
        env = dict(self.env, WHATSAPP_BRIDGE_PORT="0")
        done = subprocess.run([BIN, "bridge", "--offline"], env=env, capture_output=True, text=True, timeout=30)
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("invalid WHATSAPP_BRIDGE_PORT", done.stderr)

    def test_a_webhook_address_with_a_password_sends_basic_auth(self):
        self.env["WEBHOOK_URL"] = self.env["WEBHOOK_URL"].replace("//", "//name:pass@", 1)
        self.start()
        self.emit(message("AUTH", "hello"))
        self.until(lambda: self.hooks.seen, 20, "the webhook")
        self.assertEqual(self.hooks.auth[0], "Basic " + base64.b64encode(b"name:pass").decode())


class Clocks(Base):
    def test_each_time_is_stored_with_that_days_offset(self):
        self.env["TZ"] = "Europe/London"
        self.start()
        sent = {"SUMMER": "2026-10-25T00:59:00Z", "WINTER": "2026-10-25T01:01:00Z",
                "STILL_WINTER": "2027-03-28T00:59:00Z", "SPRUNG": "2027-03-28T01:01:00Z"}
        for msg_id, at in sent.items():
            self.emit(dict(message(msg_id, "x"), timestamp=at))
        self.until(lambda: len(self.rows("SELECT id FROM messages")) == 4, 20, "four messages")
        self.assertEqual(dict(self.rows("SELECT id, CAST(timestamp AS TEXT) FROM messages")), {
            "SUMMER": "2026-10-25 01:59:00+01:00", "WINTER": "2026-10-25 01:01:00+00:00",
            "STILL_WINTER": "2027-03-28 00:59:00+00:00", "SPRUNG": "2027-03-28 02:01:00+01:00"})


class Names(Base):
    def book(self, *rows):
        db = sqlite3.connect(os.path.join(self.tmp, "store", "whatsapp.db"), timeout=10)
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS whatsmeow_contacts (our_jid TEXT, their_jid TEXT,"
                       " first_name TEXT, full_name TEXT, push_name TEXT, business_name TEXT)")
            db.executemany("INSERT INTO whatsmeow_contacts VALUES ('440000000000@s.whatsapp.net', ?, '', ?, ?, '')", rows)
        db.close()

    def say(self, msg_id, chat, **extra):
        self.emit(dict(message(msg_id, "x", **extra), chat_jid=chat))
        self.until(lambda: self.rows("SELECT 1 FROM messages WHERE id=?", msg_id), 20, msg_id)

    def name(self, chat):
        return self.rows("SELECT COALESCE(name, '') FROM chats WHERE jid=?", chat)[0][0]

    def test_chats_are_named_as_the_go_bridge_named_them(self):
        blank, hidden, synced = ("440000000002@s.whatsapp.net", "999000000000001@lid", "440000000003@s.whatsapp.net")
        os.makedirs(os.path.join(self.tmp, "store"), exist_ok=True)
        self.book((blank, "", "  "), (hidden, "Hidden Person", ""))
        self.start()
        self.say("BLANK", blank, push_name="   ")
        self.assertEqual(self.name(blank), "440000000002")
        self.say("HIDDEN", hidden)
        self.assertEqual(self.name(hidden), "Hidden Person")
        self.emit(dict(type="history_sync", chats=[dict(jid=synced, name="From History")], messages=[
            dict(id="H1", chat_jid=synced, sender="440000000003", content="old",
                 timestamp="2026-12-24T10:00:00Z", is_from_me=False)]))
        self.until(lambda: self.rows("SELECT 1 FROM messages WHERE id='H1'"), 20, "history")
        self.book((synced, "Booked Later", ""))
        self.say("LATER", synced)
        self.assertEqual(self.name(synced), "Booked Later")

    def test_a_chat_we_open_by_sending_has_no_name_yet(self):
        self.start()
        status, body = self.api("POST", "/send", {"recipient": "440000000004@s.whatsapp.net", "message": "hello"})
        self.assertEqual(status, 200, body)
        self.assertEqual(self.name("440000000004@s.whatsapp.net"), "")


class OwnMessages(Base):
    def test_each_edit_and_delete_leaves_an_audit_line(self):
        self.start()
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        self.emit(dict(message("MINE", "first words"), is_from_me=True, timestamp=now))
        self.until(lambda: self.rows("SELECT 1 FROM messages WHERE id='MINE'"), 20, "our message")
        for path, extra in (("/edit", {"text": "second words"}), ("/revoke", {})):
            self.assertEqual(self.api("POST", path, dict(extra, chat_jid=CHAT, message_id="MINE"))[0], 200)
        mark = "[own-message-audit] "
        lines = [json.loads(line.split(mark, 1)[1]) for line in self.logs().splitlines() if mark in line]
        self.assertEqual([(a["action"], a["old_text"], a["new_text"], a["status"]) for a in lines],
                         [("edit", "first words", "second words", 200), ("delete", "second words", "", 200)])


class Calls(Base):
    def test_a_call_ends_missed_ended_or_rejected(self):
        self.start()

        def call(call_id, event, second):
            self.emit(dict(type="call", event=event, call_id=call_id, chat_jid=CHAT, from_jid="440000000001",
                           call_type="voice", timestamp=f"2026-12-25T10:00:{second:02d}Z"))

        for call_id, middle in (("MISSED", None), ("ENDED", "accept"), ("REFUSED", "reject")):
            call(call_id, "offer", 0)
            if middle:
                call(call_id, middle, 5)
            call(call_id, "offer", 9)  # a repeated offer changes nothing
            call(call_id, "terminate", 30)
        call("UNKNOWN", "accept", 1)
        self.emit(message("AFTER", "done"))
        self.until(lambda: self.rows("SELECT 1 FROM messages WHERE id='AFTER'"), 20, "the last event")
        got = {r[0]: r[1:] for r in self.rows("SELECT call_id, result, duration_sec FROM calls")}
        self.assertEqual(got, {"MISSED": ("missed", 30), "ENDED": ("ended", 30), "REFUSED": ("rejected", 30)})


class Media(Base):
    PNG = b"\x89PNG\r\n\x1a\n" + b"0" * 32

    def arrive(self, **env):
        self.env.update(env)
        with open(os.path.join(self.events, "download.jpg"), "wb") as f:
            f.write(self.PNG)
        self.start()
        link = dict(url="https://example.invalid/f")
        status = message("STATUS", "", media_type="document", filename="s.pdf", **link)
        self.emit(dict(status, chat_jid="status@broadcast"))  # as Go: never downloaded
        self.emit(message("DOC", "", media_type="document", filename="a.pdf", **link))
        self.emit(message("PIC", "", media_type="image", filename="a.jpg", **link))
        self.until(lambda: any(h.get("messageId") == "PIC" for h in self.hooks.seen), 20, "the picture's webhook")
        return next(h for h in self.hooks.seen if h.get("messageId") == "PIC")

    def fetched(self):
        """The message ids asked for: one line of the log each."""
        path = os.path.join(self.events, "download.jpg.log")
        lines = self.read(path).splitlines() if os.path.exists(path) else []
        return sorted(json.loads(line)["message_id"] for line in lines if line)

    def test_files_are_fetched_and_a_picture_goes_in_its_webhook(self):
        hook = self.arrive()
        self.assertEqual(base64.b64decode(hook["mediaBase64"]), self.PNG)
        self.assertEqual(hook["mimeType"], "image/png")
        self.until(lambda: {"DOC", "PIC"} <= set(self.fetched()), 10, "both files fetched")
        time.sleep(1)
        self.assertEqual(self.fetched(), ["DOC", "PIC"])

    def test_switched_off_nothing_is_fetched(self):
        hook = self.arrive(WHATSAPP_AUTO_DOWNLOAD_MEDIA="false")
        self.assertNotIn("mediaBase64", hook)
        self.assertEqual(self.fetched(), [])


class SlowDownloads(Base):
    delay_ms = 3000

    def test_documents_are_fetched_three_at_a_time(self):
        log = os.path.join(self.events, "download.jpg.log")
        with open(os.path.join(self.events, "download.jpg"), "wb") as f:
            f.write(Media.PNG)
        self.start()
        began = time.time()
        for i in range(3):
            self.emit(message(f"D{i}", "", media_type="document", filename="a.pdf", url="https://example.invalid/f"))
        self.until(lambda: os.path.exists(log) and self.read(log).count('"message_id"') == 3, 20, "three files")
        self.assertLess(time.time() - began, 6, "fetched one at a time")


class StartUp(Base):
    def test_hidden_identities_are_merged(self):
        self.start()
        self.stop()
        with contextlib.closing(sqlite3.connect(os.path.join(self.tmp, "store", "whatsapp.db"))) as db, db:
            db.execute("CREATE TABLE whatsmeow_lid_map (lid TEXT PRIMARY KEY, pn TEXT UNIQUE NOT NULL)")
            db.execute("INSERT INTO whatsmeow_lid_map VALUES ('990000000001', '440000000001')")
        with contextlib.closing(sqlite3.connect(self.db)) as db, db:
            db.execute("INSERT INTO chats (jid) VALUES ('990000000001@lid')")
        self.start()
        self.assertEqual(self.rows("SELECT jid FROM chats"), [("440000000001@s.whatsapp.net",)])


class HangingWebhook(Base):
    hang_hooks = True

    def test_events_are_saved_and_the_post_is_given_up(self):
        self.start()
        for i in range(10):
            self.emit(message(f"H{i}", "x"))
        self.until(lambda: len(self.rows("SELECT 1 FROM messages WHERE id LIKE 'H%'")) == 10, 5,
                   "rows, while the first webhook still hangs")
        self.until(lambda: len(self.hooks.seen) >= 2, 15, "the first POST to time out and the next to go")


class Stopping(Base):
    """launchd sends SIGTERM and kills 20s later. Events still queued were already acknowledged
    to WhatsApp, so whatever is not on disk by then is gone."""
    delay_ms = 30_000  # only sends and downloads are slow

    def burst_then_stop(self, locked_for):
        self.start()
        self.lock(locked_for)
        for i in range(40):
            self.emit(message(f"S{i:02d}", "queued"))
        time.sleep(0.5)  # the first is being saved, the rest wait in the engine
        self.assertGreater(self.waiting_events(), 30)
        self.proc.send_signal(signal.SIGTERM)
        self.assertEqual(self.proc.wait(19), 0, self.logs())
        self.assertEqual(self.waiting_events(), 0, self.logs())

    def saved_rows(self):
        return len(self.rows("SELECT 1 FROM messages WHERE id LIKE 'S%'"))

    def test_the_queue_is_saved_on_sigterm(self):
        self.burst_then_stop(3)
        self.assertEqual(self.saved_rows(), 40)

    def test_with_the_database_locked_it_is_held_on_disk(self):
        self.burst_then_stop(25)
        with open(self.db + ".pending") as f:
            held = sum(1 for line in f if '"S' in line)
        self.assertEqual(held, 40)
        self.start()
        self.until(lambda: self.saved_rows() == 40, 20, "replay after the restart")

    def test_a_slow_send_does_not_delay_it(self):
        self.start()
        threading.Thread(target=lambda: self.try_send("slow"), daemon=True).start()
        time.sleep(0.5)
        self.proc.send_signal(signal.SIGTERM)
        self.until(lambda: "saved 0 queued events" in self.logs(), 8, "intake to stop while the send hangs")

    def try_send(self, text):
        try:
            self.api("POST", "/send", {"recipient": CHAT, "message": text})
        except OSError:
            pass

    def test_downloads_in_progress_are_abandoned(self):
        with open(os.path.join(self.events, "download.jpg"), "wb") as f:
            f.write(Media.PNG)
        self.start()
        link = dict(url="https://example.invalid/f")
        # A picture is fetched for its webhook, documents beside it, and one more on request.
        self.emit(message("PIC", "", media_type="image", filename="a.jpg", **link))
        for i in range(5):
            self.emit(message(f"SDOC{i}", "", media_type="document", filename="a.pdf", **link))
        self.until(lambda: self.saved_rows() == 5, 10, "the media rows")

        def ask():
            with contextlib.suppress(OSError):
                self.api("POST", "/download", {"message_id": "SDOC4", "chat_jid": CHAT})

        threading.Thread(target=ask, daemon=True).start()
        time.sleep(1)
        for i in range(20):
            self.emit(message(f"SLATE{i:02d}", "queued"))
        began = time.time()
        self.proc.send_signal(signal.SIGTERM)
        self.assertEqual(self.proc.wait(19), 0, self.logs())
        self.assertLess(time.time() - began, 10, "waited for downloads")
        self.assertEqual(self.saved_rows(), 25, self.logs())
        self.assertNotIn("auto-download of SDOC4", self.logs(), "a queued file was started while stopping")


class Index(Base):
    """messages.db-shm is never deleted (KeepShm), and a missing database is left alone."""

    def clean_stop(self):
        self.proc.send_signal(signal.SIGTERM)
        self.proc.wait(30)

    def test_a_stopped_bridge_leaves_its_index(self):
        # Blood deleting an index by name is how rows were lost: fails if main() drops KeepShm.
        self.start()
        self.clean_stop()
        self.assertTrue(os.path.exists(self.db + "-shm"), self.logs())
        self.start()

    def test_a_database_moved_away_and_back_keeps_every_row(self):
        self.start()
        self.clean_stop()
        # Rows that are only in the -wal: written, then gone without a checkpoint.
        subprocess.run([sys.executable, "-c", ONLY_IN_WAL, self.db, CHAT], check=True)
        store = os.path.dirname(self.db)
        away = os.path.join(self.tmp, "messages.db.away")
        os.rename(self.db, away)

        def snapshot():
            found = {}
            for name in os.listdir(store):
                with open(os.path.join(store, name), "rb") as f:
                    found[name] = f.read()
            return found

        before = snapshot()
        self.assertGreater(len(before["messages.db-wal"]), 0)
        for command in ("bridge", "serve"):
            run = subprocess.run([BIN, command, "--offline"], cwd=self.tmp, env=self.env, timeout=30,
                                 stdin=subprocess.DEVNULL, capture_output=True, text=True)
            self.assertEqual(run.returncode, 1, run.stderr)
            self.assertIn("is missing but", run.stderr)
            self.assertTrue(snapshot() == before, "something in the store changed")

        os.rename(away, self.db)
        self.start()
        self.clean_stop()
        with contextlib.closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM messages").fetchone()[0], 3031)


class Build(unittest.TestCase):
    def test_a_changed_engine_source_rebuilds_the_archive(self):
        for source in ("native/wa_engine/handlers.go", "native/wa_engine/go.mod"):
            plan = subprocess.run(["make", "-n", "-W", source, "build"], cwd=REPO,
                                  capture_output=True, text=True, check=True).stdout
            self.assertIn("build.sh", plan, source)


if __name__ == "__main__":
    unittest.main(verbosity=2)
