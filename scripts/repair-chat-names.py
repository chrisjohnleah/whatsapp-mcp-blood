#!/usr/bin/env python3
"""Put back address-book names that a sender's WhatsApp profile name replaced.

Dry run unless --apply. Only one-to-one chats whose saved name is blank, the bare number or the
contact's own profile name are changed: any other name may be one somebody chose.

    repair-chat-names.py --messages store/messages.db --whatsapp store/whatsapp.db [--apply]
"""
import argparse
import sqlite3
from pathlib import Path


def repairs(db):
    """(jid, saved name, address-book name, provably overwritten) for every chat that differs."""
    books, profiles = {}, {}
    for jid, full, push in db.execute("SELECT their_jid, full_name, push_name FROM wa.whatsmeow_contacts"):
        if full:
            books[jid] = full
        if push:
            profiles.setdefault(jid, set()).add(push)
    for jid, name in db.execute("SELECT jid, name FROM chats WHERE jid LIKE '%@s.whatsapp.net' ORDER BY jid"):
        book = books.get(jid)
        if book and name != book:
            yield jid, name, book, not name or name == jid.split("@")[0] or name in profiles.get(jid, ())


def main():
    args = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    args.add_argument("--messages", required=True, type=Path)
    args.add_argument("--whatsapp", required=True, type=Path)
    args.add_argument("--apply", action="store_true", help="write the changes")
    opts = args.parse_args()
    mode = "rw" if opts.apply else "ro"
    db = sqlite3.connect(f"{opts.messages.resolve().as_uri()}?mode={mode}", uri=True, timeout=10)
    db.execute("ATTACH DATABASE ? AS wa", (f"{opts.whatsapp.resolve().as_uri()}?mode=ro",))
    found = list(repairs(db))
    for jid, name, book, proven in found:
        print(f"{'repair' if proven else 'LEFT  '} {jid}: {name!r} -> {book!r}")
    fixes = [(book, jid, name) for jid, name, book, proven in found if proven]
    if opts.apply:
        with db:
            db.executemany("UPDATE chats SET name = ? WHERE jid = ? AND name IS ?", fixes)
    print(f"{len(fixes)} {'repaired' if opts.apply else 'to repair (dry run)'}, {len(found) - len(fixes)} left alone")


if __name__ == "__main__":
    main()
