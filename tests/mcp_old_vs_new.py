#!/usr/bin/env python3
"""The Python MCP server and this one, side by side over stdio on one database.

    BRIDGE_BIN=.blood/bridge-test python3 tests/mcp_old_vs_new.py [--reads N]

Needs a checkout of the Python server (OLD_SERVER_DIR, default
~/Repositories/whatsapp-mcp/whatsapp-mcp-server, with its .venv). Both run
against a made-up database and a stub bridge; nothing real is read or sent.
Exit status 1 when any difference is not one of the NORMALISED ones below.

Normalised before comparing (reply formatting, not yet matched):
  * timestamps are compared as instants ("2026-01-01 10:00:00+00:00" vs "...T...");
  * a list is compared as a list whether it arrives as one text block per element
    (Python) or as one JSON array;
  * a field that is absent and a field that is null are the same;
  * a message's empty "content" (Python leaves it out);
  * get_chat / get_direct_chat_by_contact with nothing to show: null here, a
    pydantic "DictModel" error there;
  * get_last_interaction with nothing to show: null here, {} there.
Kept on purpose, because this server does better (counted as "explained"):
  * get_last_interaction also returns the quoted, reaction, edited and deleted fields;
  * search_contacts also returns lid, display_name, is_lid and resolved;
  * get_contact resolves numbers and LIDs through the LID map in both directions;
  * a search with non-ASCII letters ignores their case too: every Python hit is
    still found, and every extra one contains the words;
  * "%" and "_" in a chat or contact search mean themselves, not wildcards: every
    hit is one of Python's and contains the words.
Action tools are compared by the requests that reach the bridge; their reply
wording is only compared for the tools named in REPLIES.
"""

import argparse
import json
import os
import random
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
from collections import Counter
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.path.abspath(os.environ.get("BRIDGE_BIN", os.path.join(REPO, ".blood", "bridge-test")))
OLD = os.path.expanduser(os.environ.get("OLD_SERVER_DIR", "~/Repositories/whatsapp-mcp/whatsapp-mcp-server"))
OLD_PYTHON = os.environ.get("OLD_PYTHON", os.path.join(OLD, ".venv", "bin", "python"))

TIME_KEYS = {"timestamp", "last_message_time", "last_read_time", "edited_at", "deleted_at",
             "delivered_at", "read_at", "played_at"}
# Action tools whose reply must already match, not just the request they make.
REPLIES = {"mark_as_read", "download_media", "get_typing_state"}

GROUPS = [f"1203630000000000{n:02d}@g.us" for n in range(1, 8)]
PEOPLE = [f"4400000000{n:02d}" for n in range(1, 21)]
LIDS = [f"9900000000000{n:02d}" for n in range(1, 8)]
CHAT_JIDS = GROUPS + [p + "@s.whatsapp.net" for p in PEOPLE] + [x + "@lid" for x in LIDS]
NAMES = ["Alpha", "alpha team", "Bravo", "Charlie Delta", "Écho Café", "écho café two", "ZULU", "zulu_2",
         "100% sure", "under_score", "Ω mega", "Žofie", "  spaced  ", "Foxtrot", "golf", "", None]
WORDS = ["hello", "Hello", "HELLO", "invoice", "café", "CAFÉ", "naïve", "100%", "a_b", "tomorrow", "door",
         "Привет", "привет", "straße", "🎉", "x", "'quoted'", 'say "hi"', "line\nbreak", "tab\there", "%", "_"]


def make_databases(binary, env, messages_db, wa_db, seed):
    rng = random.Random(seed)
    subprocess.run([binary, "serve", "--offline"], env=dict(env, WA_SEND_DISABLED="1"), input="",
                   capture_output=True, text=True, timeout=120, check=True, cwd=env["HOME"])
    start = datetime(2025, 3, 25, tzinfo=timezone.utc)

    def stamp(at):
        style = rng.random()
        if style < 0.6:
            return at.strftime("%Y-%m-%d %H:%M:%S+00:00")
        if style < 0.75:
            return at.astimezone(timezone(timedelta(hours=1))).strftime("%Y-%m-%d %H:%M:%S+01:00")
        if style < 0.9:
            return at.strftime("%Y-%m-%dT%H:%M:%SZ")
        return (at + timedelta(milliseconds=rng.randrange(1, 999))).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + "+00:00"

    senders = PEOPLE + LIDS + [p + "@s.whatsapp.net" for p in PEOPLE[:4]] + [x + "@lid" for x in LIDS[:2]]
    messages, latest = [], {}
    moments = [start + timedelta(minutes=rng.randrange(0, 60 * 24 * 300)) for _ in range(900)]
    for n in range(2600):
        # The last chats stay empty, the first ones are busy.
        chat = CHAT_JIDS[min(int(rng.random() ** 1.7 * (len(CHAT_JIDS) - 3)), len(CHAT_JIDS) - 4)]
        at = rng.choice(moments)  # so that many messages share an instant
        mine = rng.random() < 0.3
        sender = PEOPLE[0] if mine else (rng.choice(senders) if chat.endswith("@g.us") else chat.split("@")[0])
        media = rng.choice([None] * 7 + ["", "image", "audio", "document"])
        content = rng.choice([None, ""]) if rng.random() < 0.08 else " ".join(rng.sample(WORDS, rng.randrange(1, 5)))
        text = stamp(at)
        quoted = f"M{rng.randrange(max(n, 1))}" if rng.random() < 0.1 else None
        edited = stamp(at + timedelta(minutes=3)) if rng.random() < 0.05 else None
        deleted = stamp(at + timedelta(minutes=9)) if rng.random() < 0.03 else None
        messages.append((f"M{n}", chat, sender, content, text, int(mine), media,
                         f"file{n}.jpg" if media else None, quoted, edited,
                         "before the edit" if edited else None, deleted))
        if chat not in latest or at >= latest[chat][0]:
            latest[chat] = (at, text)

    chats = []
    for i, jid in enumerate(CHAT_JIDS):
        name = NAMES[i % len(NAMES)]
        if i % 9 == 4:
            name = jid.split("@")[0]  # a placeholder: the number stands in for a name
        when = latest.get(jid, (None, None))[1]
        if i % 11 == 7:
            when = None
        if jid == CHAT_JIDS[-1]:
            when = stamp(start)  # a time, but no messages
        read = stamp(start + timedelta(days=rng.randrange(0, 300))) if rng.random() < 0.5 else None
        chats.append((jid, name, when, read))

    with sqlite3.connect(messages_db) as db:
        have = {row[1] for row in db.execute("PRAGMA table_info(chats)")}
        if "last_read_time" not in have:
            db.execute("ALTER TABLE chats ADD COLUMN last_read_time TIMESTAMP")
        db.executemany("INSERT INTO chats (jid, name, last_message_time, last_read_time) VALUES (?,?,?,?)", chats)
        db.executemany(
            "INSERT INTO messages (id, chat_jid, sender, content, timestamp, is_from_me, media_type, filename,"
            " quoted_message_id, edited_at, original_content, deleted_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", messages)
        receipts = []
        for row in rng.sample([m for m in messages if m[5]], 150):
            for reader in rng.sample(PEOPLE[1:8], rng.randrange(1, 4)):
                for kind in rng.sample(["delivered", "read", "played", "delivered"], rng.randrange(1, 3)):
                    receipts.append((row[0], row[1], reader, kind, stamp(rng.choice(moments))))
        db.executemany("INSERT OR IGNORE INTO receipts (message_id, chat_jid, reader, type, timestamp)"
                       " VALUES (?,?,?,?,?)", receipts)
    db.close()

    if os.path.exists(wa_db):
        os.remove(wa_db)
    with sqlite3.connect(wa_db) as db:
        db.executescript(
            "CREATE TABLE whatsmeow_lid_map (lid TEXT PRIMARY KEY, pn TEXT UNIQUE NOT NULL);"
            "CREATE TABLE whatsmeow_contacts (our_jid TEXT, their_jid TEXT, first_name TEXT, full_name TEXT,"
            " push_name TEXT, business_name TEXT, PRIMARY KEY (our_jid, their_jid));"
            "CREATE TABLE whatsmeow_device (jid TEXT PRIMARY KEY, lid TEXT, push_name TEXT, business_name TEXT);")
        db.executemany("INSERT INTO whatsmeow_lid_map (lid, pn) VALUES (?,?)", list(zip(LIDS[:5], PEOPLE[2:7])))
        contacts = []
        for i, person in enumerate(PEOPLE[:16]):
            contacts.append((f"{PEOPLE[0]}:1@s.whatsapp.net", f"{person}@s.whatsapp.net",
                             rng.choice(["", "First", None]), rng.choice(["", "Full Name " + str(i), "Éva Ünal", None]),
                             rng.choice(["", "Push" + str(i), "my own name", None]), rng.choice(["", "Shop", None])))
        contacts += [(f"{PEOPLE[0]}:1@s.whatsapp.net", f"{lid}@lid", None, None, "Lid " + lid[-2:], None)
                     for lid in LIDS[:4]]
        db.executemany("INSERT INTO whatsmeow_contacts VALUES (?,?,?,?,?,?)", contacts)
        db.execute("INSERT INTO whatsmeow_device VALUES (?,?,?,?)",
                   (f"{PEOPLE[0]}:1@s.whatsapp.net", "990000000000099:1@lid", "my own name", ""))
    db.close()


class Server:
    """One MCP server kept running, spoken to a line at a time."""

    def __init__(self, command, env, cwd):
        self.process = subprocess.Popen(command, env=env, cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.DEVNULL, text=True, encoding="utf-8")
        self.n = 0
        self.request("initialize", {"protocolVersion": "2025-03-26", "capabilities": {},
                                    "clientInfo": {"name": "compare", "version": "1"}})
        self.write({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def write(self, message):
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def request(self, method, params):
        self.n += 1
        self.write({"jsonrpc": "2.0", "id": self.n, "method": method, "params": params})
        while True:
            line = self.process.stdout.readline()
            if not line:
                raise RuntimeError(f"server exited during {method} {params}")
            reply = json.loads(line)
            if reply.get("id") == self.n:
                return reply

    def call(self, name, arguments):
        reply = self.request("tools/call", {"name": name, "arguments": arguments})
        if "error" in reply:
            return ("rpc error", reply["error"]["message"])
        result = reply["result"]
        content = result.get("content", [])
        if result.get("isError") and content and content[0]["text"].startswith("Error executing tool"):
            return ("tool error", content[0]["text"])
        if content and content[0]["type"] == "image":
            return ("image", content[0]["mimeType"], content[0]["data"])
        structured = result.get("structuredContent")
        if structured is not None:
            return ("ok", structured["result"] if set(structured) == {"result"} else structured)
        return ("ok", json.loads(content[0]["text"]))

    def close(self):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()


def reply_shape(tool, answer):
    """The reply-format differences listed at the top, and nothing else."""
    if tool in ("get_chat", "get_direct_chat_by_contact"):
        if answer == ("ok", None) or (answer[0] == "tool error" and "for DictModel" in answer[1]):
            return ("ok", "nothing")
    if answer[0] != "ok":
        return answer
    value = answer[1]
    if tool == "get_last_interaction" and value in (None, {}):
        return ("ok", "nothing")
    if tool == "get_last_interaction":
        extra = ("quoted_message_id", "reaction_to_message_id", "edited_at", "original_content", "deleted_at")
        value = {k: v for k, v in value.items() if k not in extra}
    if tool == "search_contacts":
        value = [{"jid": c["jid"], "name": c["name"], "phone_number": c["phone_number"]} for c in value]
    return ("ok", value)


def lid_resolved(old, new):
    """get_contact: the same contact, with more of it resolved through the LID map."""
    if old[0] != "ok" or new[0] != "ok":
        return False
    a, b = normalise(old[1]), normalise(new[1])
    phones = dict(zip(LIDS[:5], PEOPLE[2:7]))
    for lid, phone in phones.items():
        if b.get("lid") == lid or lid in a.get("jid", ""):
            break
    else:
        return False
    same_person = {a["jid"].split("@")[0], b["jid"].split("@")[0]} <= {lid, phone}
    return same_person and b.get("lid", lid) == lid and b.get("phone_number", phone) == phone


def wider_search(old, new, tool, args, old_server, new_server):
    """A non-ASCII or wildcard search: see the list at the top."""
    query = args.get("query")
    if tool not in ("list_messages", "list_chats", "search_contacts") or not isinstance(query, str):
        return False
    folded = not query.isascii()
    literal = tool != "list_messages" and ("%" in query or "_" in query)
    if not folded and not literal or old[0] != "ok" or new[0] != "ok":
        return False
    every = {"query": query}
    if tool != "search_contacts":
        every.update({k: args[k] for k in ("after", "before", "chat_jid", "sender_phone_number") if k in args})
        every.update(limit=500, **({"include_context": False} if tool == "list_messages" else {}))

    def hits(server):
        found = []
        for page in range(8):
            answer = server.call(tool, dict(every, page=page) if tool != "search_contacts" else every)
            batch = reply_shape(tool, answer)[1]
            found += batch
            if tool == "search_contacts" or len(batch) < (500 if tool == "list_messages" else 200):
                break
        return found

    def text(row):
        keys = ("content",) if tool == "list_messages" else ("jid", "name")
        return " ".join(row.get(k) or "" for k in keys).lower()

    theirs, ours = hits(old_server), hits(new_server)
    ident = "id" if tool == "list_messages" else "jid"
    their_ids, our_ids = {r[ident] for r in theirs}, {r[ident] for r in ours}
    if not all(query.lower() in text(r) for r in ours):
        return False
    if folded and not literal:
        return their_ids <= our_ids
    if literal and not folded:
        return our_ids <= their_ids
    return True


def normalise(value, key=None):
    if isinstance(value, dict):
        return {k: normalise(v, k) for k, v in value.items() if v is not None and not (k == "content" and v == "")}
    if isinstance(value, (list, tuple)):
        return [normalise(v) for v in value]
    if key in TIME_KEYS and isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return value
        return parsed.astimezone(timezone.utc).isoformat() if parsed.tzinfo else parsed.isoformat()
    return value


def maybe(rng, args, key, values, often=0.5):
    if rng.random() < often:
        args[key] = rng.choice(values)


DATES = ["2025-03-30", "2025-06-01T12:00:00", "2025-06-01 12:00", "2025-06-01T12", "20250601", "20250601T1200",
         "2025-06-01T12:00:00Z", "2025-06-01T12:00:00+01:00", "2025-06-01T12:00:00-0500", "2025-06-01T12:00:00+05",
         "2025-10-26T01:30:00", "2025-03-30T01:30:00", "2025-06-01T12:00:00.5", "2025-06-01T12:00:00.123456789",
         "2025-06-01x12:00", "2025-12-31T23:59:59,999", "2024-02-29", "", "yesterday", "2025-13-01", "2025-02-30",
         "2025-6-1", "2025-06-01T25:00", "2025-06-01T12:60", "01/06/2025", "2025-06-01T12:00:00+25:00",
         "2025-06-01T", "2025-06-01Z", "1750000000"]
INTS = [-5, -1, 0, 1, 2, 3, 7, 20, 50, 200, 201, 500, 501, 100000, "7", " 3 ", "+4", "1_000", "5.0", 2.0, True, False]
BAD_INTS = [2.5, "2.5", "abc", "", "0x5", "1e3", None, [], {}, "null", "[1]", "\u0663"]
BOOLS = [True, False, 0, 1, "true", "False", "YES", "no", "on", "off", "t", "n"]
BAD_BOOLS = [2, -1, 1.5, 2.0, "maybe", "", " true", None, [], {}]
BAD_STRINGS = [5, True, 1.5, None, ["a"], {"a": "b"}, "x" * 80]


def anywhere(rng, good, bad):
    return rng.choice(bad) if rng.random() < 0.04 else rng.choice(good)


def who(rng):
    return rng.choice(PEOPLE + LIDS + CHAT_JIDS + ["", "nobody", PEOPLE[2] + "@lid", " " + PEOPLE[3] + " "])


def chat(rng):
    return rng.choice(CHAT_JIDS + CHAT_JIDS + ["", "nobody@s.whatsapp.net", PEOPLE[1]])


def message_id(rng):
    return rng.choice([f"M{rng.randrange(2600)}"] * 9 + ["nope", "", "m1", "M1 "])


def query(rng):
    return rng.choice(WORDS + [w[1:-1] for w in WORDS if len(w) > 3] +
                      ["", "nomatch", "alpha", "ALPHA", "4400", "@g.us", "écho", "ÉCHO", "lid", " ", "my own"])


def read_case(rng):
    tool = rng.choice(["list_messages"] * 8 + ["list_chats"] * 4 + [
        "get_message_context"] * 3 + ["search_contacts", "get_contact", "get_chat", "get_direct_chat_by_contact",
                                      "get_contact_chats", "get_last_interaction", "get_message_receipts"] * 2)
    a = {}
    if tool == "list_messages":
        maybe(rng, a, "after", DATES + [None], 0.25)
        maybe(rng, a, "before", DATES + [None], 0.25)
        maybe(rng, a, "sender_phone_number", [who(rng)], 0.2)
        maybe(rng, a, "chat_jid", [chat(rng)], 0.4)
        maybe(rng, a, "query", [query(rng), query(rng), None, "null", "[]"], 0.35)
        maybe(rng, a, "limit", [anywhere(rng, INTS, BAD_INTS)], 0.6)
        maybe(rng, a, "page", [anywhere(rng, [0, 1, 2, -1, "1", 1000], BAD_INTS)], 0.35)
        maybe(rng, a, "include_context", [anywhere(rng, BOOLS, BAD_BOOLS)], 0.5)
        maybe(rng, a, "context_before", [anywhere(rng, [0, 1, 2, 3, -1, "2"], BAD_INTS)], 0.2)
        maybe(rng, a, "context_after", [anywhere(rng, [0, 1, 2, 3, -1, "2"], BAD_INTS)], 0.2)
        maybe(rng, a, "sort_by", ["newest", "oldest", "newest", "bogus", ""], 0.4)
        maybe(rng, a, "nonsense", [1, "x"], 0.05)
    elif tool == "list_chats":
        maybe(rng, a, "query", [query(rng), query(rng), None], 0.5)
        maybe(rng, a, "limit", [anywhere(rng, INTS, BAD_INTS)], 0.6)
        maybe(rng, a, "page", [anywhere(rng, [0, 1, 2, -1, "1"], BAD_INTS)], 0.35)
        maybe(rng, a, "include_last_message", [anywhere(rng, BOOLS, BAD_BOOLS)], 0.4)
        maybe(rng, a, "sort_by", ["last_active", "name", "bogus"], 0.5)
    elif tool == "search_contacts":
        a["query"] = anywhere(rng, [query(rng)], BAD_STRINGS)
    elif tool == "get_contact":
        for key in ("identifier", "phone_number", "phone"):
            maybe(rng, a, key, [who(rng), who(rng), None, ""], 0.4)
    elif tool == "get_chat":
        maybe(rng, a, "chat_jid", [anywhere(rng, [chat(rng)], BAD_STRINGS)], 0.95)
        maybe(rng, a, "include_last_message", [anywhere(rng, BOOLS, BAD_BOOLS)], 0.4)
    elif tool == "get_direct_chat_by_contact":
        maybe(rng, a, "sender_phone_number", [anywhere(rng, [who(rng)], BAD_STRINGS)], 0.95)
    elif tool == "get_contact_chats":
        maybe(rng, a, "jid", [who(rng)], 0.95)
        maybe(rng, a, "limit", [anywhere(rng, INTS, BAD_INTS)], 0.5)
        maybe(rng, a, "page", [anywhere(rng, [0, 1, -1], BAD_INTS)], 0.3)
    elif tool == "get_last_interaction":
        maybe(rng, a, "jid", [anywhere(rng, [who(rng)], BAD_STRINGS)], 0.95)
    elif tool == "get_message_context":
        maybe(rng, a, "message_id", [message_id(rng)], 0.95)
        maybe(rng, a, "before", [anywhere(rng, [0, 1, 5, 9, -1, "2"], BAD_INTS)], 0.5)
        maybe(rng, a, "after", [anywhere(rng, [0, 1, 5, 9, -1], BAD_INTS)], 0.5)
    elif tool == "get_message_receipts":
        maybe(rng, a, "message_id", [message_id(rng)], 0.95)
        maybe(rng, a, "chat_jid", [chat(rng)], 0.4)
    return tool, a


class Stub(ThreadingHTTPServer):
    """A bridge that records every request and answers as told."""

    daemon_threads = True

    def __init__(self):
        self.seen, self.answer = [], (200, {"success": True, "ok": True, "message": "done"})
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.reply()

            def do_POST(self):
                self.reply()

            def reply(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                outer.seen.append((self.command, self.path, json.loads(raw) if raw else None))
                status, body = outer.answer
                data = body if isinstance(body, bytes) else json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        super().__init__(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()


def action_cases(media):
    group, person = GROUPS[0], PEOPLE[1] + "@s.whatsapp.net"
    ids = [None, [], ["M1"], ["M1", "M1", " M2 ", ""], '["M3"]', "null", "M4", [5]]
    cases = []
    for chat_jid in (group, person, "", 5):
        for one in (None, "M1", "  M2  ", "", "  "):
            for many in ids:
                for sender in (None, PEOPLE[2]):
                    args = {"chat_jid": chat_jid}
                    if one is not None:
                        args["message_id"] = one
                    if many is not None:
                        args["message_ids"] = many
                    if sender:
                        args["sender_jid"] = sender
                    cases.append(("mark_as_read", args))
    cases = cases[::3]
    cases += [("mark_as_read", {"chat_jid": person, "message_id": "M1", "timestamp": t})
              for t in ("2026-01-01T00:00:00Z", "", None)]
    cases += [("get_typing_state", a) for a in ({}, {"chat_jid": group}, {"chat_jid": person}, {"chat_jid": ""},
                                                {"chat_jid": None}, {"chat_jid": "a b&c=d"}, {"chat_jid": 5})]
    cases += [("download_media", a) for a in ({"message_id": "M1", "chat_jid": group}, {"message_id": "M1"},
                                             {"message_id": "", "chat_jid": ""}, {"message_id": 1, "chat_jid": group})]
    cases += [("send_reaction", dict({"recipient": group, "message_id": "M1", "emoji": "+"}, **extra))
              for extra in ({}, {"from_me": True}, {"from_me": "yes"}, {"from_me": 2}, {"sender_jid": PEOPLE[2]},
                            {"nonsense": 1})]
    cases += [("send_message", a) for a in (
        {"recipient": group, "message": "hi"}, {"recipient": group, "message": "null"},
        {"recipient": group, "message": "[1]"}, {"recipient": group, "message": "hi", "mentions": None},
        {"recipient": group, "message": "hi", "mentions": [PEOPLE[2]]},
        {"recipient": group, "message": "hi", "mentions": json.dumps([PEOPLE[2]])},
        {"recipient": group, "message": "hi", "mentions": "nope"}, {"recipient": group, "message": "hi", "mentions": []},
        {"recipient": group}, {"message": "hi"}, {}, {"recipient": group, "message": 5},
        {"recipient": "x" * 90, "message": None})]
    cases += [("send_file", {"recipient": group, "media_path": p}) for p in (media, "/nowhere", "", 5)]
    cases += [("create_group", a) for a in ({"name": "made up", "participants": [PEOPLE[2]]}, {"name": 5},
                                           {"participants": "x"})]
    cases += [("set_group_name", {"group_jid": group, "name": "made up"}), ("set_group_name", {"group_jid": group})]
    cases += [("update_group_participants", {"group_jid": group, "action": "add", "participants": p})
              for p in ([PEOPLE[2]], json.dumps([PEOPLE[2]]), None, "x", [1, 2])]
    return cases


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--reads", type=int, default=3000)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--show", type=int, default=8)
    options = parser.parse_args()
    if not os.path.isfile(os.path.join(OLD, "main.py")):
        print(f"skipped: no Python server at {OLD}")
        return 0
    tmp = tempfile.mkdtemp(prefix="wa-compare-")
    stub = Stub()
    try:
        os.makedirs(os.path.join(tmp, "store"))
        messages_db, wa_db = os.path.join(tmp, "store", "messages.db"), os.path.join(tmp, "store", "whatsapp.db")
        port = stub.server_address[1]
        assert port not in (8765, 8766)
        ffmpeg = shutil.which("ffmpeg")
        # Built from scratch: nothing of this shell's reaches either server.
        env = {
            "PATH": "/usr/bin:/bin" + (os.pathsep + os.path.dirname(ffmpeg) if ffmpeg else ""),
            "HOME": tmp, "TMPDIR": tmp, "TZ": "Europe/London", "LANG": "en_GB.UTF-8",
            "WHATSAPP_API_URL": f"http://127.0.0.1:{port}/api",
            "WHATSAPP_DB_PATH": messages_db, "WHATSMEOW_DB_PATH": wa_db,
            "WHATSAPP_BRIDGE_TOKEN": "test-token-not-a-secret-0123456789",
            "WA_ALLOW_OWN_MESSAGE_CHANGES": "1", "PYTHONDONTWRITEBYTECODE": "1",
        }
        make_databases(BIN, env, messages_db, wa_db, options.seed)
        old = Server([OLD_PYTHON, "-B", os.path.join(OLD, "main.py")], env, tmp)
        new = Server([BIN, "mcp"], env, tmp)
        counts, differences = Counter(), {}

        explained = Counter()

        def compare(label, args, left, right):
            counts[label] += 1
            if normalise(left) == normalise(right):
                return
            if label == "get_contact" and lid_resolved(left, right):
                explained["get_contact through the LID map"] += 1
            elif wider_search(left, right, label, args, old, new):
                explained[f"{label} non-ASCII or wildcard search"] += 1
            else:
                differences.setdefault(label, []).append((args, left, right))

        listed = [sorted(({k: t[k] for k in ("name", "description", "inputSchema")}
                          for t in server.request("tools/list", {})["result"]["tools"]), key=lambda t: t["name"])
                  for server in (old, new)]
        compare("tools/list", {}, listed[0], listed[1])

        rng = random.Random(options.seed)
        for _ in range(options.reads):
            tool, args = read_case(rng)
            compare(tool, args, reply_shape(tool, old.call(tool, args)), reply_shape(tool, new.call(tool, args)))

        media = os.path.join(tmp, "a.jpg")
        with open(media, "wb") as out:
            out.write(b"x")
        answers = [(200, {"success": True, "ok": True, "message": "done", "path": media,
                          "typing": [{"chat_jid": GROUPS[0], "sender": PEOPLE[2]}]}),
                   (200, {"success": False, "ok": False, "message": "refused", "error": "refused"})]
        for n, answer in enumerate(answers):
            stub.answer = answer
            for tool, args in action_cases(media):
                stub.seen.clear()
                left = old.call(tool, args)
                asked = list(stub.seen)
                stub.seen.clear()
                right = new.call(tool, args)
                compare(f"{tool} request", args, asked, list(stub.seen))
                if tool in REPLIES or left[0] == "tool error" or right[0] == "tool error":
                    compare(f"{tool} reply", args, left, right)
        old.close()
        new.close()

        reads = sum(n for label, n in counts.items() if not label.endswith((" request", " reply")) and label != "tools/list")
        print(f"read calls: {reads}")
        print(f"action requests: {sum(n for l, n in counts.items() if l.endswith(' request'))}, "
              f"action replies: {sum(n for l, n in counts.items() if l.endswith(' reply'))}")
        for label, n in sorted(explained.items()):
            print(f"explained: {n} {label}")
        total = sum(len(v) for v in differences.values())
        print(f"unexplained differences: {total}")
        for label, found in sorted(differences.items()):
            print(f"\n== {label}: {len(found)} of {counts[label]}")
            for args, left, right in found[:options.show]:
                print("  args", json.dumps(args, ensure_ascii=False)[:300])
                print("   old", json.dumps(normalise(left), ensure_ascii=False)[:600])
                print("   new", json.dumps(normalise(right), ensure_ascii=False)[:600])
        return 1 if total else 0
    finally:
        stub.shutdown()
        stub.server_close()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
