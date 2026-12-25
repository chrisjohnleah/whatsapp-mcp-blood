#!/usr/bin/env python3
"""Real processes against the real binary, always `bridge --offline`: no WhatsApp anywhere.

    make process-test        # or BRIDGE_BIN=... python3 tests/multiprocess_test.py

The database lock is held by a separate process using real SQLite. Every path, port and
token is a throwaway one, and the environment is built from scratch.
"""
import json
import os
import shutil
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


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def message(msg_id, content, **extra):
    return dict(type="message", id=msg_id, chat_jid=CHAT, sender="440000000001",
                content=content, timestamp="2026-12-25T10:00:00Z", is_from_me=False, **extra)


class Hooks(ThreadingHTTPServer):
    def __init__(self):
        self.seen = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                outer.seen.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        super().__init__(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()


class Base(unittest.TestCase):
    delay_ms = 0

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wa-mp-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.db = os.path.join(self.tmp, "store", "messages.db")
        self.events = os.path.join(self.tmp, "events")
        self.sends = os.path.join(self.tmp, "sends.jsonl")
        self.log = os.path.join(self.tmp, "bridge.log")
        os.makedirs(os.path.dirname(self.db))
        os.makedirs(self.events)
        self.hooks = Hooks()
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
