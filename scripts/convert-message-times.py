#!/usr/bin/env python3
"""Rewrite times saved as "2026-12-25T11:45:51Z" into the Go bridge's "2026-12-25 11:45:51+00:00".

Readers compare these as text, so the two forms must not sit side by side. Dry run unless --apply.
Run it on the machine (and in the time zone) the bridge runs on, in this order:
  1. stop the bridge and the detectors;
  2. convert with --apply;
  3. start the new bridge;
  4. convert again with --apply --running;
  5. only then release the detectors.
Converting with the detectors up makes them take old messages as new and act on them again.
--apply refuses while a bridge holds .bridge.lock in the database's folder, unless --running.
--cursor rewrites a reader's saved "time|rowid" or "time" file, which would otherwise sort after
every new row for the rest of that day.

    convert-message-times.py --messages store/messages.db [--cursor FILE ...] [--apply [--running]]
"""
import argparse
import fcntl
import os
import re
import sqlite3
from datetime import datetime
from pathlib import Path

COLUMNS = {
    "messages": ("timestamp", "edited_at", "deleted_at"),
    "chats": ("last_message_time", "last_read_time"),
    "receipts": ("timestamp",),
    "calls": ("timestamp", "ended_at"),
}
RFC3339 = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)")


def old_form(value):
    """The same instant in local time, or None when `value` is not in the newer form."""
    if not isinstance(value, str) or not RFC3339.fullmatch(value):
        return None
    plain = re.sub(r"\.\d+", "", value).replace("Z", "+00:00")
    return datetime.fromisoformat(plain).astimezone().isoformat(sep=" ")


def main():
    args = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    args.add_argument("--messages", required=True, type=Path)
    args.add_argument("--cursor", type=Path, action="append", default=[])
    args.add_argument("--apply", action="store_true")
    args.add_argument("--running", action="store_true", help="the second pass, with the new bridge up")
    opts = args.parse_args()
    if opts.apply and not opts.running:
        # The bridge's own lock, held until we exit so none can start while we rewrite.
        lock = os.open(opts.messages.parent / ".bridge.lock", os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            args.error("a bridge is running on this store: stop it, or pass --running for the second pass")
    cursors = []
    for path in opts.cursor:  # read them all first: a wrong path must not leave the database half the job
        try:
            cursors.append((path, path.read_text()))
        except OSError as error:
            args.error(f"cannot read --cursor {path}: {error.strerror}; nothing changed")
    mode = "rw" if opts.apply else "ro"
    db = sqlite3.connect(f"{opts.messages.resolve().as_uri()}?mode={mode}", uri=True, timeout=30)
    with db:  # one transaction
        if opts.apply:
            db.execute("BEGIN IMMEDIATE")
        for table, columns in COLUMNS.items():
            have = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
            for column in (c for c in columns if c in have):
                rows = db.execute(f"SELECT rowid, {column} FROM {table} WHERE {column} LIKE '____-__-__T%'")
                changes = [(new, rowid) for rowid, value in rows.fetchall() if (new := old_form(value))]
                if opts.apply:
                    db.executemany(f"UPDATE {table} SET {column} = ? WHERE rowid = ?", changes)
                print(f"{table}.{column}: {len(changes)}")
    db.close()
    for path, text in cursors:
        time, sep, rest = text.rstrip("\n").partition("|")
        new = old_form(time)
        if new and opts.apply:
            path.write_text(f"{new}{sep}{rest}\n")
        print(f"{path}: {f'{time} -> {new}' if new else 'unchanged'}")
    print("applied" if opts.apply else "dry run: nothing changed")


if __name__ == "__main__":
    main()
