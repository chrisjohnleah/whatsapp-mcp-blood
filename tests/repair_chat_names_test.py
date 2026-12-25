"""The chat-name repair changes nothing without --apply, and then only what it can prove."""
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "repair-chat-names.py"


def jid(n):
    return f"44000000000{n}@s.whatsapp.net"


class Repair(unittest.TestCase):
    def test_dry_run_then_apply(self):
        with tempfile.TemporaryDirectory() as tmp:
            messages, whatsapp = Path(tmp, "messages.db"), Path(tmp, "whatsapp.db")
            saved = {jid(1): "Own Choice", jid(2): "440000000002", jid(3): "Kept By Hand", jid(4): "No Contact"}
            db = sqlite3.connect(messages)
            db.execute("CREATE TABLE chats (jid TEXT PRIMARY KEY, name TEXT)")
            db.executemany("INSERT INTO chats VALUES (?, ?)", saved.items())
            db.commit()
            wa = sqlite3.connect(whatsapp)
            wa.execute("CREATE TABLE whatsmeow_contacts (their_jid TEXT, full_name TEXT, push_name TEXT)")
            wa.executemany("INSERT INTO whatsmeow_contacts VALUES (?, ?, ?)",
                           [(jid(n), f"Book {n}", "Own Choice") for n in (1, 2, 3)])
            wa.commit()

            def run(*extra):
                subprocess.run([sys.executable, SCRIPT, "--messages", messages, "--whatsapp", whatsapp, *extra],
                               check=True, capture_output=True)
                return dict(db.execute("SELECT jid, name FROM chats"))

            self.assertEqual(run(), saved)
            self.assertEqual(run("--apply"), {**saved, jid(1): "Book 1", jid(2): "Book 2"})


if __name__ == "__main__":
    unittest.main()
