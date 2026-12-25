"""The time converter changes nothing without --apply, and keeps every instant."""
import fcntl
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "convert-message-times.py"


class Convert(unittest.TestCase):
    def test_dry_run_then_apply(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, cursor = Path(tmp, "messages.db"), Path(tmp, "cursor")
            db = sqlite3.connect(path)
            db.execute("CREATE TABLE messages (id TEXT, timestamp TIMESTAMP, deleted_at TIMESTAMP)")
            db.execute("CREATE TABLE chats (jid TEXT, last_message_time TIMESTAMP)")
            old = "2026-12-24 10:00:00+00:00"
            db.executemany("INSERT INTO messages VALUES (?, ?, ?)",
                           [("old", old, None), ("new", "2026-07-01T11:45:51Z", "2026-12-25T11:00:00.5Z")])
            db.execute("INSERT INTO chats VALUES ('440000000001@s.whatsapp.net', '2026-12-25T11:45:51Z')")
            db.commit()
            cursor.write_text("2026-12-25T11:45:51Z|42\n")
            run = lambda *a: subprocess.run(
                [sys.executable, "-B", str(SCRIPT), "--messages", str(path), "--cursor", str(cursor), *a],
                check=True, capture_output=True, text=True, env={**os.environ, "TZ": "Europe/London"}).stdout
            rows = lambda: db.execute("SELECT timestamp, deleted_at FROM messages ORDER BY rowid").fetchall()
            before = rows()
            self.assertIn("messages.timestamp: 1", run())
            with open(Path(tmp, ".bridge.lock"), "w") as held:  # a running bridge holds this
                fcntl.flock(held, fcntl.LOCK_EX)
                with self.assertRaises(subprocess.CalledProcessError) as refused:
                    run("--apply")
                self.assertIn("a bridge is running", refused.exception.stderr)
                self.assertEqual((rows(), cursor.read_text()), (before, "2026-12-25T11:45:51Z|42\n"))
            self.assertEqual((rows(), cursor.read_text()), (before, "2026-12-25T11:45:51Z|42\n"))
            with self.assertRaises(subprocess.CalledProcessError) as missing:
                run("--apply", "--cursor", str(Path(tmp, "no-such-cursor")))
            self.assertIn("nothing changed", missing.exception.stderr)
            self.assertEqual((rows(), cursor.read_text()), (before, "2026-12-25T11:45:51Z|42\n"))
            run("--apply")
            self.assertEqual(rows(), [(old, None), ("2026-07-01 12:45:51+01:00", "2026-12-25 11:00:00+00:00")])
            self.assertEqual(db.execute("SELECT last_message_time FROM chats").fetchone()[0], "2026-12-25 11:45:51+00:00")
            self.assertEqual(cursor.read_text(), "2026-12-25 11:45:51+00:00|42\n")
            self.assertIn("messages.timestamp: 0", run("--apply"))
            with open(Path(tmp, ".bridge.lock"), "w") as held:  # the second pass, beside the new bridge
                fcntl.flock(held, fcntl.LOCK_EX)
                self.assertIn("applied", run("--apply", "--running"))


if __name__ == "__main__":
    unittest.main()
