#!/usr/bin/env python3
"""The Python MCP server and this one, side by side over stdio on one database.

    BRIDGE_BIN=.blood/bridge-test python3 tests/mcp_old_vs_new.py [--reads N]

Needs a checkout of the Python server (OLD_SERVER_DIR, default
~/Repositories/whatsapp-mcp/whatsapp-mcp-server, with its .venv). Both run
against a made-up database and a stub bridge; nothing real is read or sent.

Compared to the character: the whole `result` of every call (text blocks,
structuredContent with its field order, isError), initialize, tools/list, and
for action tools the requests that reach the bridge. --slow adds a bridge that
takes over 30 and over 60 seconds. Exit status 1 when anything differs that is
not listed here.

Treated as the same, because it cannot be equal between two runs:
  * a Python object address in an error message ("object at 0x...");
  * the random name of the temporary file a voice note is converted into;
  * the order of keys in a request body;
  * a GET /typing the bridge hung up on is tried a second time (it only reads).
Kept on purpose, because this server does better (counted as "explained"):
  * search_contacts also returns lid, display_name, is_lid and resolved;
  * get_last_interaction also returns the quoted, reaction, edited and deleted fields;
  * get_contact resolves numbers and LIDs through the LID map in both directions;
  * a search with non-ASCII letters ignores their case too: every Python hit is
    still found, and every extra one contains the words;
  * "%" and "_" in a chat or contact search mean themselves, not wildcards: every
    hit is one of Python's and contains the words;
  * a send the bridge hangs up on says delivery is unknown, not "Request error",
    because the message may be out and a second send would repeat it.
Over http and sse the same requests go to both, and status, body, content type,
Location, Allow and whether a session id comes back are compared. Treated as
the same there:
  * session ids and ports, which are new each run;
  * how a reply is framed (length or chunks, keep-alive headers, charset) and
    the line ending of an SSE stream, where the standard allows either;
  * the detail after "Parse error:" and "Validation error:", a library's own
    description of a body no MCP client sends;
  * the log notification the Python SSE server also pushes for such a body;
  * the body and Allow header of a wrong method on the two SSE paths;
  * a "text/plain" content type on short replies Python sends without one.
"""

import argparse
import http.client
import json
import os
import random
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.path.abspath(os.environ.get("BRIDGE_BIN", os.path.join(REPO, ".blood", "bridge-test")))
OLD = os.path.expanduser(os.environ.get("OLD_SERVER_DIR", "~/Repositories/whatsapp-mcp/whatsapp-mcp-server"))
OLD_PYTHON = os.environ.get("OLD_PYTHON", os.path.join(OLD, ".venv", "bin", "python"))

EXTRA = {"search_contacts": ("lid", "display_name", "is_lid", "resolved"),
         "get_last_interaction": ("quoted_message_id", "reaction_to_message_id", "edited_at",
                                  "original_content", "deleted_at")}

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
        return answer(self.request("tools/call", {"name": name, "arguments": arguments}))

    def close(self):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()


def answer(reply):
    """What the client is given, in a form that keeps the order of every field."""
    body = {"result": reply["result"]} if "result" in reply else {"error": reply["error"]}
    text = json.dumps(body, ensure_ascii=False)
    return json.loads(re.sub(r"(object at|@) 0x[0-9a-f]+", r"\1 0x?", text))


def same(left, right):
    return json.dumps(left, ensure_ascii=False) == json.dumps(right, ensure_ascii=False)


def rows(reply):
    """The values of a successful reply, checked to be laid out as Python lays them out."""
    result = reply.get("result") or {}
    value = result.get("structuredContent")
    if result.get("isError") or value is None:
        return None
    listed = list(value) == ["result"]
    values = value["result"] if listed else [value]
    texts = [block["text"] for block in result["content"]]
    if texts != [json.dumps(v, indent=2, ensure_ascii=False) for v in values]:
        return None
    return values


def extra_fields_only(tool, old, new):
    theirs, ours = rows(old), rows(new)
    if theirs is None or ours is None or len(theirs) != len(ours):
        return False
    for a, b in zip(theirs, ours):
        for key in EXTRA.get(tool, ()):
            if a.get(key) is None:
                a.pop(key, None), b.pop(key, None)
    return same(theirs, ours)


def lid_resolved(old, new):
    """get_contact: the same contact, with more of it resolved through the LID map."""
    theirs, ours = rows(old), rows(new)
    if not theirs or not ours:
        return False
    a, b = theirs[0], ours[0]
    for lid, phone in zip(LIDS[:5], PEOPLE[2:7]):
        if b.get("lid") == lid or lid in a.get("jid", ""):
            break
    else:
        return False
    same_person = {a["jid"].split("@")[0], b["jid"].split("@")[0]} <= {lid, phone}
    return (list(a) == list(b) and same_person and b.get("lid") in (lid, None)
            and b.get("phone_number", phone) == phone)


def wider_search(old, new, tool, args, old_server, new_server):
    """A non-ASCII or wildcard search: see the list at the top."""
    query = args.get("query")
    if tool not in ("list_messages", "list_chats", "search_contacts") or not isinstance(query, str):
        return False
    folded = not query.isascii()
    literal = tool != "list_messages" and ("%" in query or "_" in query)
    if not folded and not literal or rows(old) is None or rows(new) is None:
        return False
    every = {"query": query}
    if tool != "search_contacts":
        every.update({k: args[k] for k in ("after", "before", "chat_jid", "sender_phone_number") if k in args})
        every.update(limit=500, **({"include_context": False} if tool == "list_messages" else {}))

    def hits(server):
        found = []
        for page in range(8):
            batch = rows(server.call(tool, dict(every, page=page) if tool != "search_contacts" else every))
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
    """A bridge that records every request and answers as told: (status, body),
    "drop" to hang up without a reply, or a number of seconds to wait first."""

    daemon_threads = True

    def __init__(self):
        self.seen, self.answer, self.delay = [], (200, {"success": True, "ok": True, "message": "done"}), 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.reply()

            def do_POST(self):
                self.reply()

            def reply(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                body = json.loads(raw) if raw else None
                if isinstance(body, dict) and "wa_voice_" in str(body.get("media_path")) \
                        or isinstance(body, dict) and re.search(r"/tmp\w+\.ogg$", str(body.get("media_path"))):
                    body["media_path"] = os.path.dirname(body["media_path"]) + "/<temporary>.ogg"
                outer.seen.append((self.command, self.path, body, self.headers.get("Authorization")))
                if outer.answer == "drop":
                    self.close_connection = True
                    return
                time.sleep(outer.delay)
                status, body = outer.answer
                data = body if isinstance(body, bytes) else json.dumps(body).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                except OSError:
                    pass  # the caller gave up first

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


def more_action_cases(files):
    """The rest of the action tools: sends, edits, groups and media."""
    group, other = GROUPS[0], GROUPS[1]
    person = PEOPLE[1] + "@s.whatsapp.net"
    own, theirs, audio, picture = files["own"], files["theirs"], files["audio_row"], files["picture_row"]
    cases = []
    for qid in (own[0], theirs[0], "nope", "MSG-p01", ""):
        cases.append(("send_message", {"recipient": own[1], "message": "made up", "quoted_message_id": qid,
                                       "quoted_sender_jid": PEOPLE[2], "quoted_content": "earlier"}))
        cases.append(("send_file", {"recipient": own[1], "media_path": files["picture"], "quoted_message_id": qid}))
    for text in ("made up", "WAKE_RESULT: ok", "  sent : YES", "sent: yesterday", "see\nEVIDENCE:\nx",
                 "the evidence: none", "call send_message (now)", "quoted_message_id = 1", "mcp whatsapp__send",
                 "Verified:", "éàö 🎉", ""):
        cases.append(("send_message", {"recipient": group, "message": text}))
        cases.append(("send_file", {"recipient": group, "media_path": files["picture"], "caption": text}))
    for path in (files["ogg"], files["mp3"], files["wav"], files["bad"], files["outside"], files["picture"] + ".no",
                 "", files["folder"]):
        cases.append(("send_audio_message", {"recipient": group, "media_path": path}))
    cases.append(("send_audio_message", {"recipient": "", "media_path": files["ogg"]}))
    cases.append(("send_file", {"recipient": "", "media_path": files["picture"]}))
    for extra in ({"recipient": ""}, {"message_id": ""}, {"emoji": ""}, {}):
        cases.append(("send_reaction", dict({"recipient": group, "message_id": "M1", "emoji": "+"}, **extra)))
    for tool in ("edit_message", "delete_message"):
        for chat_jid, mid in ((own[1], own[0]), (theirs[1], theirs[0]), (other, own[0]), (PEOPLE[1], "nope"),
                              (own[1], "MSG-p01"), ("", own[0]), (own[1], "")):
            args = {"chat_jid": chat_jid, "message_id": mid}
            if tool == "edit_message":
                args["new_text"] = "made up"
            cases.append((tool, args))
    cases += [("edit_message", {"chat_jid": own[1], "message_id": own[0], "new_text": t})
              for t in ("  ", "", "SENT: no")]
    for name in ("made up", "  made up  ", "", "  ", "OBJECTIVE: x", "é 🎉"):
        cases.append(("create_group", {"name": name, "participants": ["+44 (0) 00-000", PEOPLE[2], PEOPLE[2]]}))
        cases.append(("set_group_name", {"group_jid": group, "name": name}))
    for participants in ([], [""], ["  "], ["+"], [PEOPLE[2] + "@s.whatsapp.net"], [" 440 000 000 003 "]):
        cases.append(("create_group", {"name": "made up", "participants": participants}))
    for jid in (group, " " + group + " ", "440000000001", ""):
        cases.append(("set_group_name", {"group_jid": jid, "name": "made up"}))
        for action in ("add", " REMOVE ", "promote", "demote", "ban", ""):
            cases.append(("update_group_participants",
                          {"group_jid": jid, "action": action, "participants": [PEOPLE[2]]}))
    for row in (audio, picture, theirs, ("nope", group)):
        for force in (False, True):
            cases.append(("transcribe_audio", {"message_id": row[0], "chat_jid": row[1], "force": force}))
    for row in (picture, ("nope", group)):
        for size in (None, 16, 0, -1, 100000):
            args = {"message_id": row[0], "chat_jid": row[1]}
            if size is not None:
                args["max_dimension"] = size
            cases.append(("view_media", args))
    return cases


PICTURE_REPLY = {"success": True, "ok": True, "message": "done"}


def bridge_answers(files):
    """(label, status and body) for each way a bridge can answer."""
    done = dict(PICTURE_REPLY, path=files["picture"], typing=[{"chat_jid": GROUPS[0], "sender": PEOPLE[2]}],
                jid=GROUPS[2], failed=[], results=[{"jid": PEOPLE[2], "error": 0}], name="Renamed")
    partly = dict(done, failed=[{"jid": PEOPLE[2] + "@s.whatsapp.net", "error": 403}, {"error": "409"}],
                  results=[{"jid": PEOPLE[2], "error": 408}, {"jid": PEOPLE[3]}])
    out = [("ok", (200, done)), ("partly", (200, partly)),
           ("refused", (200, {"success": False, "ok": False, "message": "refused", "error": "refused"})),
           ("bare", (200, {})), ("not json", (200, b"<html>nope</html>")), ("a list", (200, b"[1]")),
           ("empty", (200, b""))]
    for status in (400, 401, 403, 404, 409, 500, 502):
        out.append((f"HTTP {status} json", (status, {"success": False, "ok": False, "error": "no", "message": "no"})))
        out.append((f"HTTP {status} text", (status, b"  plain failure\n")))
    out.append(("HTTP 500 empty", (500, b"")))
    out.append(("HTTP 201", (201, done)))
    out.append(("dropped", "drop"))
    return out


def picture_files(tmp, ffmpeg):
    """Media in and outside the folder a bridge would accept."""
    folder = os.path.join(tmp, "media")
    os.makedirs(folder)
    files = {"folder": folder}
    for name, path in (("ogg", "n.ogg"), ("bad", "bad.mp3"), ("mp3", "n.mp3"), ("wav", "n.wav"),
                       ("picture", "p.png"), ("outside", "../outside.wav")):
        files[name] = os.path.normpath(os.path.join(folder, path))
    with open(files["ogg"], "wb") as out:
        out.write(b"OggS")
    with open(files["bad"], "wb") as out:
        out.write(b"not audio")

    def make(source, target):
        subprocess.run([ffmpeg, "-v", "error", "-f", "lavfi", "-i", source, *(
            ["-frames:v", "1"] if target.endswith(".png") else []), target], check=True)

    make("sine=duration=1", files["mp3"])
    make("sine=duration=1", files["wav"])
    make("sine=duration=1", files["outside"])
    make("color=c=red:size=64x48", files["picture"])
    return files


def over_the_network(command, env, cwd, transport):
    """What one server answers over http or sse, as comparable rows."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    assert port not in (8765, 8766)
    process = subprocess.Popen(command, env=dict(env, WHATSAPP_MCP_TRANSPORT=transport, WHATSAPP_MCP_PORT=str(port)),
                               cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    opened, rows_seen = [], []

    def open_(method, path, body=None, headers={}):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        opened.extend((response, connection))
        return response

    def plain(text):
        text = re.sub(r"[0-9a-f]{32}", "<id>", text.replace(str(port), "PORT").replace("\r\n", "\n"))
        return re.sub(r'((?:Parse|Validation) error:)(?:[^"\\]|\\.)*', r"\1 ...", text)

    def note(label, response, body):
        kind = (response.getheader("content-type") or "").split(";")[0]
        text, allow = plain(body), response.getheader("allow")
        if transport == "sse" and response.status == 405:
            text, allow, kind = "", None, ""
        if not text or kind == "text/plain":
            kind = ""
        rows_seen.append((label, response.status, text, kind, plain(response.getheader("location") or ""), allow,
                          response.getheader("mcp-session-id") is not None))

    def send(label, method, path, message=None, headers={}):
        body = message if message is None or isinstance(message, str) else json.dumps(message)
        response = open_(method, path, body, headers)
        note(label, response, response.read().decode())
        return response

    def event(stream):
        lines = []
        while True:
            line = stream.readline().decode().rstrip("\r\n")
            if line.startswith(":"):
                continue
            if not line and lines:
                return "\n".join(lines)
            if not line:
                continue
            lines.append(line)

    ping = {"jsonrpc": "2.0", "id": 2, "method": "ping"}
    init = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                       "clientInfo": {"name": "compare", "version": "1"}}}
    call = {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "list_chats", "arguments": {}}}
    note_ = {"jsonrpc": "2.0", "method": "notifications/initialized"}
    try:
        for _ in range(200):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.05)
        if transport == "http":
            accept = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
            first = send("initialize", "POST", "/mcp", init, accept)
            known = dict(accept, **{"mcp-session-id": first.getheader("mcp-session-id"),
                                    "mcp-protocol-version": "2025-06-18"})
            for label, message, headers in [
                    ("initialized", note_, known), ("ping", ping, known), ("call", call, known),
                    ("list", {"jsonrpc": "2.0", "id": "s", "method": "tools/list"}, known),
                    ("no session", ping, accept), ("bad session", ping, dict(known, **{"mcp-session-id": "nope"})),
                    ("json only", ping, dict(known, Accept="application/json")),
                    ("any accept", ping, dict(known, Accept="*/*")),
                    ("content type", ping, dict(known, **{"Content-Type": "text/plain"})),
                    ("not json", "{nope", known), ("not rpc", {"id": 1}, known),
                    ("version", ping, dict(known, **{"mcp-protocol-version": "1999-01-01"})),
                    ("host", ping, dict(known, Host="evil.example")),
                    ("origin", ping, dict(known, Origin="http://evil.example")),
                    ("local origin", ping, dict(known, Origin="http://localhost:3000"))]:
                send(label, "POST", "/mcp", message, headers)
            send("trailing slash", "POST", "/mcp/", ping, known)
            send("other path", "GET", "/nothing")
            send("put", "PUT", "/mcp", None, known)
            send("get without sse", "GET", "/mcp", None, dict(known, Accept="application/json"))
            stream = open_("GET", "/mcp", None, known)
            note("stream", stream, "")
            send("second stream", "GET", "/mcp", None, known)
            send("delete", "DELETE", "/mcp", None, known)
            send("after delete", "POST", "/mcp", ping, known)
        else:
            stream = open_("GET", "/sse", None, {"Accept": "text/event-stream"})
            first = event(stream)
            note("stream", stream, plain(first))
            endpoint = first.split("data: ")[1]
            kind = {"Content-Type": "application/json"}
            for label, message in [("initialize", init), ("initialized", note_), ("ping", ping), ("call", call)]:
                send(label, "POST", endpoint, message, kind)
                if "id" in message:
                    rows_seen.append((f"{label} on the stream", plain(event(stream))))
            for label, method, path, message, headers in [
                    ("no session id", "POST", "/messages/", ping, kind),
                    ("bad session id", "POST", "/messages/?session_id=zzz", ping, kind),
                    ("unknown session", "POST", "/messages/?session_id=" + "0" * 32, ping, kind),
                    ("not json", "POST", endpoint, "{nope", kind),
                    ("content type", "POST", endpoint, ping, {"Content-Type": "text/plain"}),
                    ("host", "POST", endpoint, ping, dict(kind, Host="evil.example")),
                    ("stream host", "GET", "/sse", None, {"Host": "evil.example"}),
                    ("stream origin", "GET", "/sse", None, {"Origin": "http://evil.example"}),
                    ("trailing slash", "GET", "/sse/", None, {}),
                    ("missing slash", "POST", "/messages?session_id=" + "0" * 32, ping, kind),
                    ("get messages", "GET", "/messages/", None, {}), ("post sse", "POST", "/sse", ping, kind)]:
                send(label, method, path, message, headers)
    finally:
        for one in opened:
            one.close()
        process.kill()
        process.wait()
    return rows_seen


def unsure_delivery(tool, old, new):
    """Python's "Request error" for a send the bridge dropped, against ours."""
    if tool not in ("send_message", "send_file", "send_audio_message"):
        return False
    one, other = old.get("result", {}), new.get("result", {})
    left, right = one.get("structuredContent") or {}, other.get("structuredContent") or {}
    return (list(left) == list(right) and left.get("success") is False and right.get("success") is False
            and one.get("isError") == other.get("isError")
            and left.get("message", "").startswith("Request error: ")
            and right.get("message", "").startswith("Delivery unknown: "))


def once(seen):
    """The requests, with an immediately repeated typing read counted once."""
    return [one for i, one in enumerate(seen) if not (i and one == seen[i - 1] and one[0] == "GET")]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--reads", type=int, default=3000)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--show", type=int, default=8)
    parser.add_argument("--slow", action="store_true")
    options = parser.parse_args()
    if not os.path.isfile(os.path.join(OLD, "main.py")):
        print(f"skipped: no Python server at {OLD}")
        return 0
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        print("skipped: ffmpeg is needed")
        return 0
    tmp = os.path.realpath(tempfile.mkdtemp(prefix="wa-compare-"))
    stub = Stub()
    servers = []
    try:
        os.makedirs(os.path.join(tmp, "store"))
        messages_db, wa_db = os.path.join(tmp, "store", "messages.db"), os.path.join(tmp, "store", "whatsapp.db")
        port = stub.server_address[1]
        assert port not in (8765, 8766)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            dead = probe.getsockname()[1]
        assert dead not in (8765, 8766)
        files = picture_files(tmp, ffmpeg)
        # Built from scratch: nothing of this shell's reaches either server.
        env = {
            "PATH": "/usr/bin:/bin" + os.pathsep + os.path.dirname(ffmpeg),
            "HOME": tmp, "TMPDIR": tmp, "TZ": "Europe/London", "LANG": "en_GB.UTF-8",
            "WHATSAPP_API_URL": f"http://127.0.0.1:{port}/api",
            "WHATSAPP_DB_PATH": messages_db, "WHATSMEOW_DB_PATH": wa_db,
            "WHATSAPP_MEDIA_ROOTS": files["folder"],
            "WHATSAPP_BRIDGE_TOKEN": "test-token-not-a-secret-0123456789",
            "WA_ALLOW_OWN_MESSAGE_CHANGES": "1", "PYTHONDONTWRITEBYTECODE": "1",
        }
        make_databases(BIN, env, messages_db, wa_db, options.seed)
        with sqlite3.connect(messages_db) as db:
            pick = lambda where: db.execute(f"SELECT id, chat_jid FROM messages WHERE {where} ORDER BY id").fetchone()
            files["own"] = pick(f"is_from_me = 1 AND deleted_at IS NULL AND chat_jid = '{GROUPS[0]}'")
            files["theirs"] = pick(f"is_from_me = 0 AND chat_jid = '{GROUPS[0]}'")
            files["audio_row"] = pick("media_type = 'audio'")
            files["picture_row"] = pick("media_type = 'image'")
        db.close()

        def pair(**changed):
            made = (Server([OLD_PYTHON, "-B", os.path.join(OLD, "main.py")], dict(env, **changed), tmp),
                    Server([BIN, "mcp"], dict(env, **changed), tmp))
            servers.extend(made)
            return made

        old, new = pair()
        counts, explained, differences = Counter(), Counter(), {}

        def compare(label, args, left, right, servers_used=None):
            counts[label] += 1
            if same(left, right):
                return
            tool = label.split()[0]
            if unsure_delivery(tool, left, right):
                explained["dropped send reads as delivery unknown"] += 1
            elif tool == "get_contact" and lid_resolved(left, right):
                explained["get_contact through the LID map"] += 1
            elif tool in EXTRA and extra_fields_only(tool, left, right):
                explained[f"{tool} extra fields"] += 1
            elif wider_search(left, right, tool, args, *(servers_used or (old, new))):
                explained[f"{tool} non-ASCII or wildcard search"] += 1
            else:
                differences.setdefault(label, []).append((args, left, right))

        def both(label, method, params, using=None):
            a, b = using or (old, new)
            compare(label, params, answer(a.request(method, params)), answer(b.request(method, params)))

        for version in ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25", "2099-01-01", "", None):
            both("protocol initialize", "initialize", {"protocolVersion": version or "1", "capabilities": {},
                                                       "clientInfo": {"name": "compare", "version": "1"}})
        for method in ("ping", "tools/list", "prompts/list", "resources/list", "resources/templates/list",
                       "logging/setLevel", "completion/complete", "bogus/method"):
            both(f"protocol {method}", method, {})
        both("protocol unknown tool", "tools/call", {"name": "nope", "arguments": {}})
        both("protocol no tool name", "tools/call", {"arguments": {}})

        rng = random.Random(options.seed)
        for _ in range(options.reads):
            tool, args = read_case(rng)
            compare(tool, args, old.call(tool, args), new.call(tool, args))
        reads = sum(n for label, n in counts.items() if not label.startswith("protocol "))

        absent = os.path.join(tmp, "store", "none.db")

        def forget():
            if os.path.exists(absent):
                os.remove(absent)

        def act(label, tool, args, using=None):
            a, b = using or (old, new)
            forget()
            stub.seen.clear()
            left = a.call(tool, args)
            asked = once(stub.seen)
            forget()
            stub.seen.clear()
            right = b.call(tool, args)
            if label == "no database" and os.path.exists(absent):
                differences.setdefault("a database was created", []).append((args, tool, "new server"))
            compare(f"{tool} request", args, json.loads(json.dumps(asked, sort_keys=True)),
                    json.loads(json.dumps(once(stub.seen), sort_keys=True)))
            compare(f"{tool} reply ({label})", args, left, right, using)

        answers = bridge_answers(files)
        every = action_cases(files["picture"]) + more_action_cases(files)
        for n, (label, reply) in enumerate(answers):
            stub.answer = reply
            # Every case against the plain answers, one in seven against each failure.
            chosen = every if label in ("ok", "refused") else every[n % 7::7]
            for tool, args in chosen:
                act(label, tool, args)

        one_of_each = list({tool: (tool, args) for tool, args in reversed(every)}.values())
        for label, changed in (("dead bridge", {"WHATSAPP_API_URL": f"http://127.0.0.1:{dead}/api"}),
                               ("no database", {"WHATSAPP_DB_PATH": absent}),
                               ("read-only seat", {"WA_SEND_DISABLED": "1"})):
            using = pair(**changed)
            stub.answer = answers[0][1]
            cases = every[::3] + one_of_each
            for tool, args in cases:
                if label == "read-only seat" and tool == "mark_as_read":
                    continue  # this server sends no read receipts from a read-only seat
                act(label, tool, args, using)
            for tool, args in [read_case(rng) for _ in range(80)] if label == "no database" else []:
                forget()
                left = using[0].call(tool, args)
                forget()
                compare(f"{tool} ({label})", args, left, using[1].call(tool, args), using)

        if options.slow:
            stub.answer = answers[0][1]
            for seconds, tool, args in (
                    (33, "send_message", {"recipient": GROUPS[0], "message": "slow"}),
                    (33, "mark_as_read", {"chat_jid": PEOPLE[1] + "@s.whatsapp.net", "message_id": "M1"}),
                    (62, "set_group_name", {"group_jid": GROUPS[0], "name": "slow"})):
                stub.delay = seconds
                act(f"{seconds}s slow", tool, args)
            stub.delay = 0

        for transport in ("http", "sse"):
            left = over_the_network([OLD_PYTHON, "-B", os.path.join(OLD, "main.py")], env, tmp, transport)
            right = over_the_network([BIN, "mcp"], env, tmp, transport)
            for one, other in zip(left, right):
                compare(f"{transport} {one[0]}", {}, list(one), list(other))
            if len(left) != len(right):
                differences.setdefault(f"{transport} rows", []).append(({}, len(left), len(right)))

        actions = sum(n for label, n in counts.items() if " reply (" in label)
        print(f"read calls: {reads}")
        print(f"action calls: {actions}, bridge requests compared: "
              f"{sum(n for label, n in counts.items() if label.endswith(' request'))}")
        print(f"protocol checks: {sum(n for label, n in counts.items() if label.startswith('protocol '))}")
        print(f"http and sse checks: {sum(n for l, n in counts.items() if l.startswith(('http ', 'sse ')))}")
        for label, n in sorted(explained.items()):
            print(f"explained: {n} {label}")
        total = sum(len(v) for v in differences.values())
        print(f"unexplained differences: {total}")
        for label, found in sorted(differences.items()):
            print(f"\n== {label}: {len(found)} of {counts[label]}")
            for args, left, right in found[:options.show]:
                a, b = json.dumps(left, ensure_ascii=False), json.dumps(right, ensure_ascii=False)
                differ = next((k for k, (x, y) in enumerate(zip(a, b)) if x != y), min(len(a), len(b)))
                print("  args", json.dumps(args, ensure_ascii=False)[:300])
                print("   old", a[max(0, differ - 200):differ + 400])
                print("   new", b[max(0, differ - 200):differ + 400])
        return 1 if total else 0
    finally:
        for server in servers:
            server.close()
        stub.shutdown()
        stub.server_close()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
