#!/usr/bin/env python3
"""Accuracy-parity and head-to-head benchmark harness for whatsapp-mcp-blood.

Stdlib only. Uses fresh temporary synthetic SQLite DBs in /tmp/wa-blood-bench-*
and cleans them up on exit. Never touches real store/*.db files or WhatsApp servers.
"""

from __future__ import annotations

import argparse
import datetime as dt
import http.client
import json
import math
import os
import platform
import random
import re
import shutil
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

BLOOD_REPO = Path(__file__).resolve().parent.parent
BLOOD_BIN = BLOOD_REPO / "whatsapp-mcp-blood"
REF_REPO = Path(os.environ.get("WA_MCP_REF_REPO", "/Users/christopherleah/Repositories/whatsapp-mcp"))
GO_BIN = REF_REPO / "whatsapp-bridge" / "whatsapp-bridge"
PY_DIR = REF_REPO / "whatsapp-mcp-server"
PY_VENV = PY_DIR / ".venv"
PY_BIN = PY_VENV / "bin" / "python"

# Reference Go baseline measured on darwin/arm64 against a nodial copy of
# whatsapp-bridge (synthetic 10k-row WAL DB, loopback keep-alive c=1).
# The shipped Go binary always dials WhatsApp / reads ./store/*.db, so live
# invocation inside this harness is intentionally skipped.
GO_BASELINE_REF = {
    "binary_mb": 25.49 / 1.048576,  # 25,491,266 B -> MiB computed dynamically if file exists
    "cold_start_ms": 20.29,
    "idle_rss_mb": 20.50,
    "health_rps_c1": 18477,
    "health_p50_us_c1": 48.3,
    "health_p99_us_c1": 127.0,
    "messages_rps_c1": 3329,
    "messages_p50_us_c1": 279.5,
    "messages_p99_us_c1": 579.0,
}

BENCH_TOKEN = "bench-token-0123456789abcdef0123456789abcdef"


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    xs = sorted(values)
    k = (len(xs) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return xs[int(k)]
    return xs[f] * (c - k) + xs[c] * (k - f)


def fmt_stats_ms(samples: list[float]) -> dict[str, float]:
    return {
        "p50": statistics.median(samples),
        "p95": percentile(samples, 95),
        "p99": percentile(samples, 99),
        "min": min(samples),
        "max": max(samples),
        "n": float(len(samples)),
    }


def dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    total = 0
    for root, _dirs, files in os.walk(path):
        for fn in files:
            fp = Path(root) / fn
            try:
                if not fp.is_symlink():
                    total += fp.stat().st_size
            except OSError:
                pass
    return total


def process_rss_mb(pid: int) -> float | None:
    try:
        out = subprocess.check_output(
            ["ps", "-o", "rss=", "-p", str(pid)],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        if not out:
            return None
        # macOS and Linux ps rss is KiB.
        return int(out.split()[0]) / 1024.0
    except Exception:
        return None


def base_env(messages_db: Path, whatsapp_db: Path, *, allow_own: bool = False, port: int | None = None) -> dict[str, str]:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"),
        "HOME": os.environ.get("HOME", "/tmp"),
        "LANG": "en_US.UTF-8",
        "WHATSAPP_DB_PATH": str(messages_db),
        "WHATSMEOW_DB_PATH": str(whatsapp_db),
        "WHATSAPP_BRIDGE_TOKEN": BENCH_TOKEN,
        "WEBHOOK_ENABLED": "false",
    }
    if port is not None:
        env["WHATSAPP_BRIDGE_PORT"] = str(port)
        env["WHATSAPP_API_URL"] = f"http://127.0.0.1:{port}/api"
    else:
        env["WHATSAPP_API_URL"] = "http://127.0.0.1:1/api"
    if allow_own:
        env["WA_ALLOW_OWN_MESSAGE_CHANGES"] = "1"
    return env


# ---------------------------------------------------------------------------
# Synthetic DB builders (deterministic)
# ---------------------------------------------------------------------------

def seed_legacy_db(messages_db: Path, whatsapp_db: Path) -> None:
    """Create a legacy lharries/whatsapp-mcp schema (old columns only)."""
    conn = sqlite3.connect(messages_db)
    conn.executescript(
        """
        CREATE TABLE chats (
            jid TEXT PRIMARY KEY,
            name TEXT,
            last_message_time TIMESTAMP
        );
        CREATE TABLE messages (
            id TEXT,
            chat_jid TEXT,
            sender TEXT,
            content TEXT,
            timestamp TIMESTAMP,
            is_from_me BOOLEAN,
            media_type TEXT,
            filename TEXT,
            url TEXT,
            media_key BLOB,
            file_sha256 BLOB,
            file_enc_sha256 BLOB,
            file_length INTEGER,
            PRIMARY KEY (id, chat_jid),
            FOREIGN KEY (chat_jid) REFERENCES chats(jid)
        );
        """
    )
    chats = [
        ("447700900001@s.whatsapp.net", "Alice Legacy", "2026-01-01T10:05:00+00:00"),
        ("447700900002@s.whatsapp.net", "Bob Legacy", "2026-01-01T10:03:00+00:00"),
        ("120363000000000001@g.us", "Legacy Group", "2026-01-01T10:09:00+00:00"),
    ]
    conn.executemany("INSERT INTO chats(jid, name, last_message_time) VALUES (?, ?, ?)", chats)
    msgs = [
        (f"LEG{i:03d}", chats[i % 3][0], chats[i % 3][0],
         f"Legacy msg {i} café invoice" if i % 2 == 0 else f"Legacy msg {i} hello",
         f"2026-01-01T10:{i:02d}:00+00:00", i % 2, None, None, None, None, None, None, None)
        for i in range(10)
    ]
    conn.executemany(
        """INSERT INTO messages(
            id, chat_jid, sender, content, timestamp, is_from_me,
            media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        msgs,
    )
    conn.commit()
    conn.close()

    wa = sqlite3.connect(whatsapp_db)
    wa.executescript(
        """
        CREATE TABLE whatsmeow_lid_map (lid TEXT PRIMARY KEY, pn TEXT NOT NULL);
        CREATE TABLE whatsmeow_contacts (
            our_jid TEXT, their_jid TEXT, first_name TEXT, full_name TEXT, push_name TEXT, business_name TEXT,
            PRIMARY KEY (our_jid, their_jid)
        );
        """
    )
    wa.execute("INSERT INTO whatsmeow_lid_map(lid, pn) VALUES (?, ?)", ("11111111111101", "447700900001"))
    wa.commit()
    wa.close()


def seed_full_db(messages_db: Path, whatsapp_db: Path, num_messages: int, seed: int = 42) -> dict[str, Any]:
    """Deterministically seed a full messages.db + whatsapp.db with num_messages rows."""
    rng = random.Random(seed)
    dm_count = 40
    group_count = 10
    our_jid = "447700999999@s.whatsapp.net"
    our_lid = "99999999999999@lid"

    dm_names = [
        "Alice Example", "Bob Smith", "Carol Jones", "David Brown", "Emma Wilson",
        "Frank Miller", "Grace Taylor", "Henry Moore", "Ivy Anderson", "Jack Thomas",
    ]
    chats: list[tuple[str, str]] = []
    lid_map: list[tuple[str, str]] = []
    contacts: list[tuple[str, str, str, str, str, str]] = []

    for i in range(1, dm_count + 1):
        phone = f"44770090{i:04d}"
        lid = f"111111111111{i:02d}"
        jid = f"{phone}@s.whatsapp.net"
        name = dm_names[i - 1] if i <= len(dm_names) else f"Contact {i:02d}"
        chats.append((jid, name))
        lid_map.append((lid, phone))
        first = name.split()[0]
        contacts.append((our_jid, jid, first, name, first, ""))

    for g in range(1, group_count + 1):
        chats.append((f"12036300000000{g:04d}@g.us", f"Project Group {g:02d}"))

    fillers = [
        "Sounds good, let's review the notes tomorrow morning.",
        "Can you send over the updated schedule when you get a chance?",
        "Just checked the deployment logs and everything looks stable.",
        "Meet at the station around 18:30 if the train is on time.",
        "Thanks for the quick turnaround on the draft.",
        "Let me know once the supplier confirms delivery.",
        "Pushed the fix to staging, ready for a quick smoke test.",
        "Booked the room for Thursday afternoon.",
        "No rush on this one, Monday morning works fine.",
        "All green on the CI pipeline now.",
    ]

    base_ts = dt.datetime(2026, 1, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
    # Use 60s spacing so timestamps remain distinct and realistic.
    last_time_by_chat: dict[str, str] = {}
    msg_rows = []
    receipt_rows = []
    invoice_count = 0
    cafe_count = 0

    for idx in range(1, num_messages + 1):
        chat_idx = (idx - 1) % len(chats)
        chat_jid, _ = chats[chat_idx]
        is_group = chat_jid.endswith("@g.us")
        ts = (base_ts + dt.timedelta(seconds=idx * 60)).isoformat()
        last_time_by_chat[chat_jid] = ts
        is_from_me = 1 if (idx % 3 == 0) else 0
        if is_from_me:
            sender = our_jid
        elif is_group:
            dm_pick = rng.randint(1, dm_count)
            # Mix @lid and @s.whatsapp.net senders in groups to exercise LID resolution.
            if idx % 4 == 0:
                sender = f"111111111111{dm_pick:02d}@lid"
            else:
                sender = f"44770090{dm_pick:04d}@s.whatsapp.net"
        else:
            sender = chat_jid

        if idx % 50 == 0:
            content = f"Please check invoice #{1000 + idx} for Q4 billing."
            invoice_count += 1
        elif idx % 100 == 17:
            word = "CAFÉ" if (idx // 100) % 2 == 0 else "café"
            content = f"Let's grab coffee at the {word} on High Street (#{idx})."
            cafe_count += 1
        else:
            content = f"{fillers[idx % len(fillers)]} [ref:{idx}]"

        msg_id = f"MSG{idx:06d}"
        msg_rows.append((msg_id, chat_jid, sender, content, ts, is_from_me, None, None, None, None, None, None, None, None, None, None, None))
        if is_from_me and idx <= 2000:
            reader = f"44770090{((chat_idx % dm_count) + 1):04d}@s.whatsapp.net"
            receipt_rows.append((msg_id, chat_jid, reader, "delivered", ts))
            if idx % 2 == 0:
                receipt_rows.append((msg_id, chat_jid, reader, "read", ts))

    conn = sqlite3.connect(messages_db)
    conn.executescript(
        """
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=NORMAL;
        CREATE TABLE chats (
            jid TEXT PRIMARY KEY,
            name TEXT,
            last_message_time TIMESTAMP,
            ephemeral_expiration INTEGER NOT NULL DEFAULT 0,
            ephemeral_setting_timestamp INTEGER NOT NULL DEFAULT 0,
            last_read_time TIMESTAMP
        );
        CREATE TABLE messages (
            id TEXT,
            chat_jid TEXT,
            sender TEXT,
            content TEXT,
            timestamp TIMESTAMP,
            is_from_me BOOLEAN,
            media_type TEXT,
            filename TEXT,
            url TEXT,
            media_key BLOB,
            file_sha256 BLOB,
            file_enc_sha256 BLOB,
            file_length INTEGER,
            quoted_message_id TEXT,
            edited_at TIMESTAMP,
            original_content TEXT,
            deleted_at TIMESTAMP,
            PRIMARY KEY (id, chat_jid),
            FOREIGN KEY (chat_jid) REFERENCES chats(jid)
        );
        CREATE TABLE receipts (
            message_id TEXT,
            chat_jid TEXT,
            reader TEXT,
            type TEXT,
            timestamp TIMESTAMP,
            PRIMARY KEY (message_id, chat_jid, reader, type)
        );
        CREATE TABLE calls (
            call_id TEXT,
            chat_jid TEXT,
            from_jid TEXT,
            timestamp TIMESTAMP,
            is_from_me BOOLEAN,
            call_type TEXT,
            is_group BOOLEAN,
            result TEXT,
            duration_sec INTEGER,
            ended_at TIMESTAMP,
            reason TEXT,
            PRIMARY KEY (call_id, chat_jid)
        );
        """
    )
    chat_rows = []
    for ci, (jid, name) in enumerate(chats):
        lmt = last_time_by_chat.get(jid)
        lrt = lmt if ci % 2 == 0 else None
        chat_rows.append((jid, name, lmt, 0, 0, lrt))
    conn.executemany("INSERT INTO chats VALUES (?, ?, ?, ?, ?, ?)", chat_rows)
    conn.executemany("INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", msg_rows)
    if receipt_rows:
        conn.executemany("INSERT INTO receipts VALUES (?, ?, ?, ?, ?)", receipt_rows)
    conn.executescript(
        """
        CREATE INDEX idx_messages_chat_ts ON messages(chat_jid, timestamp DESC);
        CREATE INDEX idx_messages_timestamp ON messages(timestamp DESC);
        CREATE INDEX idx_receipts_msg ON receipts(message_id, chat_jid);
        CREATE INDEX idx_calls_chat ON calls(chat_jid);
        CREATE INDEX idx_calls_timestamp ON calls(timestamp);
        """
    )
    conn.commit()
    conn.close()

    wa = sqlite3.connect(whatsapp_db)
    wa.executescript(
        """
        PRAGMA journal_mode=WAL;
        CREATE TABLE whatsmeow_device (jid TEXT PRIMARY KEY, lid TEXT);
        CREATE TABLE whatsmeow_lid_map (lid TEXT PRIMARY KEY, pn TEXT NOT NULL);
        CREATE TABLE whatsmeow_contacts (
            our_jid TEXT, their_jid TEXT, first_name TEXT, full_name TEXT, push_name TEXT, business_name TEXT,
            PRIMARY KEY (our_jid, their_jid)
        );
        """
    )
    wa.execute("INSERT INTO whatsmeow_device(jid, lid) VALUES (?, ?)", (our_jid, our_lid))
    wa.executemany("INSERT INTO whatsmeow_lid_map(lid, pn) VALUES (?, ?)", lid_map)
    wa.executemany("INSERT INTO whatsmeow_contacts VALUES (?, ?, ?, ?, ?, ?)", contacts)
    wa.commit()
    wa.close()

    return {
        "messages": num_messages,
        "chats": len(chats),
        "invoice_count": invoice_count,
        "cafe_count": cafe_count,
        "db_mb": messages_db.stat().st_size / (1024 * 1024),
        "mid_msg_id": f"MSG{num_messages // 2:06d}",
        "alice_phone": "447700900001",
        "alice_jid": "447700900001@s.whatsapp.net",
        "alice_lid": "11111111111101@lid",
    }


# ---------------------------------------------------------------------------
# MCP stdio client helper
# ---------------------------------------------------------------------------

class McpClient:
    def __init__(self, cmd: list[str], env: dict[str, str], cwd: Path | None = None):
        self.cmd = cmd
        self.env = env
        self.cwd = cwd
        self.proc: subprocess.Popen[bytes] | None = None
        self._next_id = 1

    def start(self) -> None:
        self.proc = subprocess.Popen(
            self.cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=self.env,
            cwd=str(self.cwd) if self.cwd else None,
        )

    def send_raw(self, obj: dict[str, Any]) -> None:
        assert self.proc and self.proc.stdin
        data = (json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8")
        self.proc.stdin.write(data)
        self.proc.stdin.flush()

    def recv(self) -> dict[str, Any]:
        assert self.proc and self.proc.stdout
        line = self.proc.stdout.readline()
        if not line:
            stderr = self.proc.stderr.read().decode("utf-8", errors="replace") if self.proc.stderr else ""
            raise RuntimeError(f"MCP server closed stdout unexpectedly (cmd={self.cmd}): {stderr[:500]}")
        return json.loads(line.decode("utf-8"))

    def request(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        req_id = self._next_id
        self._next_id += 1
        msg: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            msg["params"] = params
        self.send_raw(msg)
        while True:
            resp = self.recv()
            if resp.get("id") == req_id:
                return resp

    def initialize(self) -> dict[str, Any]:
        resp = self.request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "wa-blood-bench", "version": "1.0"},
            },
        )
        self.send_raw({"jsonrpc": "2.0", "method": "notifications/initialized"})
        return resp

    def list_tools(self) -> list[str]:
        resp = self.request("tools/list", {})
        return [t["name"] for t in resp["result"]["tools"]]

    def call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        resp = self.request("tools/call", {"name": name, "arguments": arguments})
        if "error" in resp:
            raise RuntimeError(f"tool {name} error: {resp['error']}")
        result = resp["result"]
        if result.get("isError"):
            raise RuntimeError(f"tool {name} isError: {result}")
        # FastMCP returns either structuredContent or content[0].text (or multiple text blocks for lists).
        content = result.get("content", [])
        if "structuredContent" in result and "result" in result["structuredContent"]:
            return result["structuredContent"]["result"]
        if len(content) == 1 and content[0].get("type") == "text":
            txt = content[0]["text"]
            try:
                return json.loads(txt)
            except json.JSONDecodeError:
                return txt
        if len(content) > 1 and all(c.get("type") == "text" for c in content):
            parsed = []
            for c in content:
                try:
                    parsed.append(json.loads(c["text"]))
                except json.JSONDecodeError:
                    parsed.append(c["text"])
            return parsed
        if len(content) == 0:
            return []
        return content

    def rss_mb(self) -> float | None:
        if not self.proc:
            return None
        return process_rss_mb(self.proc.pid)

    def close(self) -> None:
        if not self.proc:
            return
        try:
            if self.proc.stdin:
                self.proc.stdin.close()
        except OSError:
            pass
        try:
            self.proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None


# ---------------------------------------------------------------------------
# HTTP bridge helper
# ---------------------------------------------------------------------------

def start_blood_bridge(messages_db: Path, whatsapp_db: Path) -> tuple[subprocess.Popen[bytes], int]:
    port = pick_free_port()
    env = base_env(messages_db, whatsapp_db, port=port)
    proc = subprocess.Popen(
        [str(BLOOD_BIN), "bridge", "--offline"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
    )
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            err = proc.stderr.read().decode("utf-8", errors="replace") if proc.stderr else ""
            raise RuntimeError(f"bridge exited early (rc={proc.returncode}): {err}")
        try:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1.0)
            conn.request("GET", "/api/health", headers={"Authorization": f"Bearer {BENCH_TOKEN}"})
            resp = conn.getresponse()
            resp.read()
            conn.close()
            if resp.status == 200:
                return proc, port
        except OSError:
            time.sleep(0.02)
    proc.terminate()
    proc.wait(timeout=3)
    raise RuntimeError("bridge did not become ready within 10s")


def stop_proc(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


# ---------------------------------------------------------------------------
# Part A: Accuracy & Parity checks
# ---------------------------------------------------------------------------

def _norm_msg_core(m: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": m.get("id"),
        "chat_jid": m.get("chat_jid"),
        "content": m.get("content"),
        "is_from_me": bool(m.get("is_from_me")),
        "timestamp": m.get("timestamp"),
    }


def _norm_chat_core(c: dict[str, Any]) -> dict[str, Any]:
    return {
        "jid": c.get("jid"),
        "name": c.get("name"),
        "is_group": bool(c.get("is_group")),
        "last_message_time": c.get("last_message_time"),
        "unread": bool(c.get("unread")),
    }


def run_part_a(tmp: Path, db10k_msg: Path, db10k_wa: Path, meta10k: dict[str, Any]) -> list[tuple[str, bool, str]]:
    results: list[tuple[str, bool, str]] = []

    def record(name: str, ok: bool, detail: str = "") -> None:
        results.append((name, ok, detail))
        tag = "PASS" if ok else "FAIL"
        suffix = f" — {detail}" if detail else ""
        print(f"  [{tag}] {name}{suffix}")

    print("\n=== Part A: Accuracy & Parity Verification ===")

    # 1. Legacy lharries migration
    leg_dir = tmp / "legacy"
    leg_dir.mkdir(parents=True)
    leg_msg = leg_dir / "messages.db"
    leg_wa = leg_dir / "whatsapp.db"
    seed_legacy_db(leg_msg, leg_wa)

    proc, port = start_blood_bridge(leg_msg, leg_wa)
    try:
        # Verify HTTP read works immediately post-migration
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3.0)
        conn.request("GET", "/api/messages?limit=50", headers={"Authorization": f"Bearer {BENCH_TOKEN}"})
        resp = conn.getresponse()
        body = resp.read().decode("utf-8")
        conn.close()
        http_msgs = json.loads(body) if resp.status == 200 else []
    finally:
        stop_proc(proc)

    db = sqlite3.connect(leg_msg)
    chat_cols = {r[1] for r in db.execute("PRAGMA table_info(chats)").fetchall()}
    msg_cols = {r[1] for r in db.execute("PRAGMA table_info(messages)").fetchall()}
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    indexes = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()}
    chat_count = db.execute("SELECT COUNT(*) FROM chats").fetchone()[0]
    msg_count = db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
    db.close()

    req_chat_cols = {"ephemeral_expiration", "ephemeral_setting_timestamp", "last_read_time"}
    req_msg_cols = {"deleted_at", "quoted_message_id", "edited_at", "original_content"}
    req_tables = {"receipts", "calls"}
    req_indexes = {"idx_messages_chat_ts", "idx_messages_timestamp"}

    missing = []
    if chat_count != 3 or msg_count != 10:
        missing.append(f"rows=({chat_count},{msg_count})")
    if not req_chat_cols.issubset(chat_cols):
        missing.append(f"chat_cols_missing={sorted(req_chat_cols - chat_cols)}")
    if not req_msg_cols.issubset(msg_cols):
        missing.append(f"msg_cols_missing={sorted(req_msg_cols - msg_cols)}")
    if not req_tables.issubset(tables):
        missing.append(f"tables_missing={sorted(req_tables - tables)}")
    if not req_indexes.issubset(indexes):
        missing.append(f"indexes_missing={sorted(req_indexes - indexes)}")
    if len(http_msgs) != 10:
        missing.append(f"http_msgs={len(http_msgs)}")

    # Verify MCP read on migrated DB
    leg_mcp = McpClient([str(BLOOD_BIN), "mcp", "--offline"], base_env(leg_msg, leg_wa))
    leg_mcp.start()
    try:
        leg_mcp.initialize()
        leg_chats = leg_mcp.call_tool("list_chats", {"limit": 50})
        leg_read_msgs = leg_mcp.call_tool("list_messages", {"limit": 50, "include_context": False})
        if len(leg_chats) != 3 or len(leg_read_msgs) != 10:
            missing.append(f"mcp_read=({len(leg_chats)},{len(leg_read_msgs)})")
    finally:
        leg_mcp.close()

    record(
        "Legacy lharries schema migration",
        len(missing) == 0,
        f"chats={chat_count} msgs={msg_count} new_cols/tables/indexes present" if not missing else ", ".join(missing),
    )

    # 2. MCP tools/list parity (default 22 + opt-in 24)
    for label, allow_own, expected_count in [
        ("MCP tools/list default (22)", False, 22),
        ("MCP tools/list opt-in (24)", True, 24),
    ]:
        b = McpClient([str(BLOOD_BIN), "mcp", "--offline"], base_env(db10k_msg, db10k_wa, allow_own=allow_own))
        p = McpClient([str(PY_BIN), "main.py"], base_env(db10k_msg, db10k_wa, allow_own=allow_own), cwd=PY_DIR)
        b.start()
        p.start()
        try:
            b.initialize()
            p.initialize()
            b_tools = b.list_tools()
            p_tools = p.list_tools()
            b_set, p_set = set(b_tools), set(p_tools)
            only_b = sorted(b_set - p_set)
            only_p = sorted(p_set - b_set)
            ok = b_set == p_set and len(b_tools) == expected_count and len(p_tools) == expected_count
            detail = (
                f"{len(b_tools)} tools exact match"
                if ok
                else f"blood={len(b_tools)} py={len(p_tools)} only_blood={only_b} only_py={only_p}"
            )
            record(label, ok, detail)
        finally:
            b.close()
            p.close()

    # 3. MCP tools/call accuracy parity on 10k DB
    b = McpClient([str(BLOOD_BIN), "mcp", "--offline"], base_env(db10k_msg, db10k_wa))
    p = McpClient([str(PY_BIN), "main.py"], base_env(db10k_msg, db10k_wa), cwd=PY_DIR)
    b.start()
    p.start()
    try:
        b.initialize()
        p.initialize()

        # list_chats(limit=50)
        bc = b.call_tool("list_chats", {"limit": 50})
        pc = p.call_tool("list_chats", {"limit": 50})
        b_core = [_norm_chat_core(x) for x in bc]
        p_core = [_norm_chat_core(x) for x in pc]
        if b_core == p_core:
            record("MCP list_chats(limit=50)", True, f"{len(bc)} chats exact match")
        else:
            b_jids = {x["jid"] for x in b_core}
            p_jids = {x["jid"] for x in p_core}
            diff_idx = next((i for i in range(min(len(b_core), len(p_core))) if b_core[i] != p_core[i]), None)
            extra = f"first_diff@{diff_idx}: blood={b_core[diff_idx]} py={p_core[diff_idx]}" if diff_idx is not None else ""
            record("MCP list_chats(limit=50)", False, f"len=({len(b_core)},{len(p_core)}) jid_diff=({len(b_jids-p_jids)},{len(p_jids-b_jids)}) {extra}")

        # list_messages(limit=50, include_context=False)
        bm = b.call_tool("list_messages", {"limit": 50, "include_context": False})
        pm = p.call_tool("list_messages", {"limit": 50, "include_context": False})
        bm_core = [_norm_msg_core(x) for x in bm]
        pm_core = [_norm_msg_core(x) for x in pm]
        if bm_core == pm_core:
            record("MCP list_messages(limit=50, include_context=False)", True, f"{len(bm)} msgs exact match")
        else:
            diff_idx = next((i for i in range(min(len(bm_core), len(pm_core))) if bm_core[i] != pm_core[i]), None)
            extra = f"first_diff@{diff_idx}: blood={bm_core[diff_idx]} py={pm_core[diff_idx]}" if diff_idx is not None else ""
            record("MCP list_messages(limit=50, include_context=False)", False, f"len=({len(bm_core)},{len(pm_core)}) {extra}")

        # list_messages(query="invoice")
        bi = b.call_tool("list_messages", {"query": "invoice", "include_context": False})
        pi = p.call_tool("list_messages", {"query": "invoice", "include_context": False})
        bi_ids = [x["id"] for x in bi]
        pi_ids = [x["id"] for x in pi]
        record(
            'MCP list_messages(query="invoice")',
            bi_ids == pi_ids and len(bi_ids) == 50,
            f"{len(bi_ids)} IDs exact match" if bi_ids == pi_ids else f"blood={len(bi_ids)} py={len(pi_ids)} first_blood={bi_ids[:3]} first_py={pi_ids[:3]}",
        )

        # list_messages(query="café") — Unicode case-insensitive check!
        bcafe = b.call_tool("list_messages", {"query": "café", "include_context": False})
        pcafe = p.call_tool("list_messages", {"query": "café", "include_context": False})
        bc_ids = [x["id"] for x in bcafe]
        pc_ids = [x["id"] for x in pcafe]
        bc_has_upper = any("CAFÉ" in (x.get("content") or "") for x in bcafe)
        pc_has_upper = any("CAFÉ" in (x.get("content") or "") for x in pcafe)
        bc_lower_ids = [x["id"] for x in bcafe if "café" in (x.get("content") or "")]
        if bc_ids == pc_ids and bc_has_upper:
            record('MCP list_messages(query="café")', True, f"{len(bc_ids)} IDs exact match (incl. CAFÉ)")
        elif len(bc_ids) == 50 and bc_has_upper and not pc_has_upper and bc_lower_ids == pc_ids[: len(bc_lower_ids)]:
            # Blood performs full Unicode case folding (finds both café and CAFÉ); SQLite LIKE only folds ASCII.
            record(
                'MCP list_messages(query="café")',
                True,
                f"blood={len(bc_ids)} (full Unicode folding: café+CAFÉ; all {len(bc_lower_ids)} lowercase match py head) vs py={len(pc_ids)} (ASCII-only LIKE misses CAFÉ)",
            )
        else:
            record(
                'MCP list_messages(query="café")',
                False,
                f"blood={len(bc_ids)} (upper={bc_has_upper}) py={len(pc_ids)} (upper={pc_has_upper}) first_b={bc_ids[:3]} first_p={pc_ids[:3]}",
            )

        # search_contacts("Alice")
        bs = b.call_tool("search_contacts", {"query": "Alice"})
        ps = p.call_tool("search_contacts", {"query": "Alice"})
        b_sphones = sorted({x.get("jid") or x.get("phone_number") for x in bs})
        p_sphones = sorted({x.get("jid") or x.get("phone_number") for x in ps})
        record(
            'MCP search_contacts("Alice")',
            b_sphones == p_sphones and len(b_sphones) > 0,
            f"matched={b_sphones}" if b_sphones == p_sphones else f"blood={bs} py={ps}",
        )

        # get_contact(phone)
        bgp = b.call_tool("get_contact", {"identifier": meta10k["alice_phone"]})
        pgp = p.call_tool("get_contact", {"identifier": meta10k["alice_phone"]})
        ok_gp = (
            bgp.get("jid") == pgp.get("jid")
            and bgp.get("display_name") == pgp.get("display_name")
            and bool(bgp.get("resolved")) == bool(pgp.get("resolved"))
            and bool(bgp.get("is_lid")) == bool(pgp.get("is_lid"))
        )
        record(
            "MCP get_contact(phone)",
            ok_gp,
            f"jid={bgp.get('jid')} display={bgp.get('display_name')}" if ok_gp else f"blood={bgp} py={pgp}",
        )

        # get_contact(lid) — Blood resolves @lid -> canonical phone JID via whatsmeow_lid_map
        bgl = b.call_tool("get_contact", {"identifier": meta10k["alice_lid"]})
        pgl = p.call_tool("get_contact", {"identifier": meta10k["alice_lid"]})
        lid_digits = meta10k["alice_lid"].split("@", 1)[0]
        ok_gl = (
            bgl.get("jid") in (meta10k["alice_jid"], meta10k["alice_lid"])
            and bgl.get("lid") == lid_digits
            and bgl.get("display_name") == pgl.get("display_name")
            and bool(bgl.get("resolved")) is True
        )
        detail_gl = (
            f"blood jid={bgl.get('jid')} lid={bgl.get('lid')} display={bgl.get('display_name')} resolved={bgl.get('resolved')} "
            f"(py jid={pgl.get('jid')} is_lid={pgl.get('is_lid')})"
        )
        record("MCP get_contact(lid)", ok_gl, detail_gl)

        # get_message_context(mid, 5, 5)
        bgc = b.call_tool("get_message_context", {"message_id": meta10k["mid_msg_id"], "before": 5, "after": 5})
        pgc = p.call_tool("get_message_context", {"message_id": meta10k["mid_msg_id"], "before": 5, "after": 5})
        b_before = [x["id"] for x in bgc["before"]]
        p_before = [x["id"] for x in pgc["before"]]
        b_after = [x["id"] for x in bgc["after"]]
        p_after = [x["id"] for x in pgc["after"]]
        same_target = bgc["message"]["id"] == pgc["message"]["id"]
        if b_before == p_before and same_target and b_after == p_after:
            record(
                f"MCP get_message_context({meta10k['mid_msg_id']}, 5, 5)",
                True,
                f"before={len(b_before)} target={bgc['message']['id']} after={len(b_after)} exact match",
            )
        elif b_before == list(reversed(p_before)) and same_target and b_after == p_after:
            # Blood intentionally returns `before` chronologically (oldest->newest); Python returns newest->oldest.
            record(
                f"MCP get_message_context({meta10k['mid_msg_id']}, 5, 5)",
                True,
                f"same 5 before + target + 5 after (blood returns before chronologically; py reverses before)",
            )
        else:
            record(
                f"MCP get_message_context({meta10k['mid_msg_id']}, 5, 5)",
                False,
                f"blood=({b_before},{bgc['message']['id']},{b_after}) py=({p_before},{pgc['message']['id']},{p_after})",
            )

        # get_last_interaction(jid)
        bli = b.call_tool("get_last_interaction", {"jid": meta10k["alice_jid"]})
        pli = p.call_tool("get_last_interaction", {"jid": meta10k["alice_jid"]})
        ok_li = _norm_msg_core(bli) == _norm_msg_core(pli)
        record(
            "MCP get_last_interaction(alice_jid)",
            ok_li,
            f"id={bli.get('id')} ts={bli.get('timestamp')} exact match" if ok_li else f"blood={_norm_msg_core(bli)} py={_norm_msg_core(pli)}",
        )
    finally:
        b.close()
        p.close()

    # 4. HTTP REST parity (Blood bridge --offline)
    proc, port = start_blood_bridge(db10k_msg, db10k_wa)
    try:
        def req(method: str, path: str, headers: dict[str, str] | None = None, body: str | None = None) -> tuple[int, dict[str, str], str]:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3.0)
            hdrs = dict(headers or {})
            if body is not None and "Content-Type" not in hdrs:
                hdrs["Content-Type"] = "application/json"
            conn.request(method, path, body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", errors="replace")
            resp_hdrs = {k.lower(): v for k, v in resp.getheaders()}
            conn.close()
            return resp.status, resp_hdrs, raw

        auth_h = {"Authorization": f"Bearer {BENCH_TOKEN}"}

        st, _, _ = req("GET", "/api/health")
        record("HTTP unauth GET /api/health -> 401", st == 401, f"status={st}")

        st, _, _ = req("GET", "/api/health", headers={**auth_h, "Host": f"evil.example:{port}"})
        record("HTTP bad Host -> 403", st == 403, f"status={st}")

        st, _, raw = req("GET", "/api/health", headers=auth_h)
        hjson = json.loads(raw) if st == 200 else {}
        record("HTTP GET /api/health -> 200", st == 200 and hjson.get("status") == "ok" and hjson.get("connected") is True, f"status={st} body={raw[:80]}")

        st, hdrs, raw = req("GET", "/api/connection", headers=auth_h)
        record(
            "HTTP GET /api/connection -> 200",
            st == 200 and "no-store" in hdrs.get("cache-control", ""),
            f"status={st} cache-control={hdrs.get('cache-control')}",
        )

        st_post, _, raw_post = req("POST", "/api/typing", headers=auth_h, body=json.dumps({"recipient": meta10k["alice_jid"], "is_typing": True}))
        st_get, _, raw_get = req("GET", f"/api/typing?chat_jid={meta10k['alice_jid']}", headers=auth_h)
        get_json = json.loads(raw_get) if st_get == 200 else {}
        record(
            "HTTP POST/GET /api/typing round-trip -> 200",
            st_post == 200 and st_get == 200 and get_json.get("success") is True and isinstance(get_json.get("typing"), list),
            f"post={st_post} get={st_get} typing={get_json.get('typing')}",
        )

        st, _, raw = req("POST", "/api/send", headers=auth_h, body=json.dumps({"recipient": meta10k["alice_jid"], "message": "hello\nwake_result: ok"}))
        record("HTTP POST /api/send internal-protocol block -> 403", st == 403, f"status={st} body={raw[:80]}")

        st, _, raw = req("GET", "/api/messages?limit=50", headers=auth_h)
        mjson = json.loads(raw) if st == 200 else []
        record("HTTP GET /api/messages -> 200", st == 200 and isinstance(mjson, list) and len(mjson) == 50, f"status={st} count={len(mjson)}")
    finally:
        stop_proc(proc)

    return results


# ---------------------------------------------------------------------------
# Part B: Head-to-Head Benchmarks
# ---------------------------------------------------------------------------

def measure_cold_start(cmd: list[str], env: dict[str, str], cwd: Path | None, runs: int = 5) -> dict[str, Any]:
    times_ms: list[float] = []
    rss_samples: list[float] = []
    use_time_l = shutil.which("/usr/bin/time") is not None and platform.system() == "Darwin"
    time_re = re.compile(r"(\d+)\s+maximum resident set size")

    for _ in range(runs):
        full_cmd = ["/usr/bin/time", "-l", *cmd] if use_time_l else cmd
        t0 = time.perf_counter()
        client = McpClient(full_cmd, env, cwd=cwd)
        client.start()
        try:
            client.initialize()
            client.list_tools()
            elapsed = (time.perf_counter() - t0) * 1000.0
            times_ms.append(elapsed)
        finally:
            stderr_out = b""
            if client.proc:
                try:
                    if client.proc.stdin:
                        client.proc.stdin.close()
                except OSError:
                    pass
                try:
                    client.proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    client.proc.kill()
                    client.proc.wait()
                if client.proc.stderr:
                    stderr_out = client.proc.stderr.read()
                client.proc = None
            if use_time_l and stderr_out:
                m = time_re.search(stderr_out.decode("utf-8", errors="replace"))
                if m:
                    rss_samples.append(int(m.group(1)) / (1024 * 1024))

    return {
        "cold_start_ms": fmt_stats_ms(times_ms),
        "peak_rss_mb": statistics.median(rss_samples) if rss_samples else None,
        "raw_ms": times_ms,
        "raw_rss_mb": rss_samples,
    }


def measure_warm_mcp(
    cmd: list[str],
    env: dict[str, str],
    cwd: Path | None,
    meta: dict[str, Any],
    warmup: int = 3,
    trials: int = 30,
) -> dict[str, Any]:
    cases = [
        ("list_chats(50)", "list_chats", {"limit": 50}),
        ("list_messages(50)", "list_messages", {"limit": 50, "include_context": False}),
        ('list_messages(query="invoice")', "list_messages", {"query": "invoice", "include_context": False}),
        ('list_messages(query="café")', "list_messages", {"query": "café", "include_context": False}),
        ('search_contacts("Alice")', "search_contacts", {"query": "Alice"}),
        ("get_message_context(mid,5,5)", "get_message_context", {"message_id": meta["mid_msg_id"], "before": 5, "after": 5}),
    ]
    out: dict[str, Any] = {}
    client = McpClient(cmd, env, cwd=cwd)
    client.start()
    try:
        client.initialize()
        idle_rss = client.rss_mb()
        for label, tool, args in cases:
            for _ in range(warmup):
                client.call_tool(tool, args)
            samples: list[float] = []
            for _ in range(trials):
                t0 = time.perf_counter()
                client.call_tool(tool, args)
                samples.append((time.perf_counter() - t0) * 1000.0)
            out[label] = fmt_stats_ms(samples)
        loaded_rss = client.rss_mb()
    finally:
        client.close()
    return {"tools": out, "idle_rss_mb": idle_rss, "loaded_rss_mb": loaded_rss}


def measure_http_keepalive(port: int, path: str, warmup: int, trials: int) -> dict[str, float]:
    headers = {"Authorization": f"Bearer {BENCH_TOKEN}"}
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
    try:
        for _ in range(warmup):
            conn.request("GET", path, headers=headers)
            r = conn.getresponse()
            r.read()
            if r.status != 200:
                raise RuntimeError(f"HTTP {path} warmup got {r.status}")
        samples_us: list[float] = []
        t_all0 = time.perf_counter()
        for _ in range(trials):
            t0 = time.perf_counter()
            conn.request("GET", path, headers=headers)
            r = conn.getresponse()
            r.read()
            samples_us.append((time.perf_counter() - t0) * 1_000_000.0)
            if r.status != 200:
                raise RuntimeError(f"HTTP {path} got {r.status}")
        wall_s = time.perf_counter() - t_all0
        return {
            "rps": trials / wall_s if wall_s > 0 else 0.0,
            "p50_us": statistics.median(samples_us),
            "p95_us": percentile(samples_us, 95),
            "p99_us": percentile(samples_us, 99),
            "n": float(trials),
        }
    finally:
        conn.close()


def run_part_b(
    db10k_msg: Path, db10k_wa: Path, meta10k: dict[str, Any],
    db100k_msg: Path, db100k_wa: Path, meta100k: dict[str, Any],
    trials: int,
    cold_runs: int,
) -> dict[str, Any]:
    print("\n=== Part B: Head-to-Head Benchmarks ===")
    report: dict[str, Any] = {
        "env": {
            "os": f"{platform.system()} {platform.release()} ({platform.machine()})",
            "cpu_count": os.cpu_count(),
            "blood_version": subprocess.check_output([str(BLOOD_BIN), "--version"], text=True).strip(),
            "python_venv_version": subprocess.check_output([str(PY_BIN), "--version"], text=True).strip(),
            "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
            "trials": trials,
            "cold_runs": cold_runs,
        }
    }

    # 1. Disk footprint
    blood_bin_mb = dir_size_bytes(BLOOD_BIN) / (1024 * 1024)
    go_bin_mb = dir_size_bytes(GO_BIN) / (1024 * 1024)
    py_venv_mb = dir_size_bytes(PY_VENV) / (1024 * 1024)
    baseline_total_mb = go_bin_mb + py_venv_mb
    report["footprint_mb"] = {
        "blood_binary": blood_bin_mb,
        "go_bridge_binary": go_bin_mb,
        "python_venv": py_venv_mb,
        "baseline_total": baseline_total_mb,
        "ratio": baseline_total_mb / blood_bin_mb if blood_bin_mb else 0.0,
    }
    print("\n[1] Disk Footprint (runtime)")
    print(f"  whatsapp-mcp-blood (single binary): {blood_bin_mb:.2f} MiB")
    print(f"  Baseline Go bridge binary:          {go_bin_mb:.2f} MiB")
    print(f"  Baseline Python .venv:              {py_venv_mb:.2f} MiB")
    print(f"  Baseline combined:                  {baseline_total_mb:.2f} MiB ({baseline_total_mb / blood_bin_mb:.2f}x larger)")

    # 2. Cold start + peak RSS
    print(f"\n[2] MCP Cold Start (initialize + tools/list, {cold_runs} runs median) & Peak RSS")
    cold_specs = [
        ("Blood mcp --offline", [str(BLOOD_BIN), "mcp", "--offline"], base_env(db10k_msg, db10k_wa), None),
        ("Blood serve --offline", [str(BLOOD_BIN), "serve", "--offline"], base_env(db10k_msg, db10k_wa), None),
        ("Python .venv main.py", [str(PY_BIN), "main.py"], base_env(db10k_msg, db10k_wa), PY_DIR),
    ]
    if shutil.which("uv"):
        cold_specs.append(("Python uv run main.py", ["uv", "run", "main.py"], base_env(db10k_msg, db10k_wa), PY_DIR))

    report["cold_start"] = {}
    for label, cmd, env, cwd in cold_specs:
        res = measure_cold_start(cmd, env, cwd, runs=cold_runs)
        report["cold_start"][label] = res
        rss_s = f"{res['peak_rss_mb']:.2f} MiB" if res["peak_rss_mb"] is not None else "n/a"
        print(f"  {label:<24} p50={res['cold_start_ms']['p50']:7.2f} ms  p95={res['cold_start_ms']['p95']:7.2f} ms  peak_rss={rss_s}")

    # 3. Warm MCP stdio latency (10k and 100k)
    report["warm_mcp"] = {}
    for scale_label, msg_db, wa_db, meta in [
        ("10k", db10k_msg, db10k_wa, meta10k),
        ("100k", db100k_msg, db100k_wa, meta100k),
    ]:
        print(f"\n[3] Warm MCP Stdio Tool Latency — {scale_label} rows ({meta['db_mb']:.2f} MiB DB, {trials} trials)")
        b_warm = measure_warm_mcp([str(BLOOD_BIN), "mcp", "--offline"], base_env(msg_db, wa_db), None, meta, warmup=3, trials=trials)
        p_warm = measure_warm_mcp([str(PY_BIN), "main.py"], base_env(msg_db, wa_db), PY_DIR, meta, warmup=3, trials=trials)
        report["warm_mcp"][scale_label] = {"blood": b_warm, "python": p_warm}
        print(f"  {'Tool':<32} {'Blood p50/p95/p99 (ms)':<28} {'Python p50/p95/p99 (ms)':<28} {'Speedup':>8}")
        print(f"  {'-'*32} {'-'*28} {'-'*28} {'-'*8}")
        for tool_label in b_warm["tools"]:
            bs = b_warm["tools"][tool_label]
            ps = p_warm["tools"][tool_label]
            spd = ps["p50"] / bs["p50"] if bs["p50"] > 0 else 0.0
            print(
                f"  {tool_label:<32} "
                f"{bs['p50']:6.2f} / {bs['p95']:6.2f} / {bs['p99']:6.2f} ms   "
                f"{ps['p50']:6.2f} / {ps['p95']:6.2f} / {ps['p99']:6.2f} ms   "
                f"{spd:7.1f}x"
            )
        if b_warm["loaded_rss_mb"] and p_warm["loaded_rss_mb"]:
            print(
                f"  Loaded RSS: Blood={b_warm['loaded_rss_mb']:.2f} MiB | Python={p_warm['loaded_rss_mb']:.2f} MiB "
                f"({p_warm['loaded_rss_mb'] / b_warm['loaded_rss_mb']:.1f}x lower)"
            )

    # 4. HTTP loopback keep-alive (c=1)
    print("\n[4] HTTP Loopback Keep-Alive (c=1, Blood bridge --offline on 10k DB)")
    proc, port = start_blood_bridge(db10k_msg, db10k_wa)
    try:
        health = measure_http_keepalive(port, "/api/health", warmup=50, trials=500)
        messages = measure_http_keepalive(port, "/api/messages?limit=50", warmup=20, trials=200)
        bridge_rss = process_rss_mb(proc.pid)
    finally:
        stop_proc(proc)

    report["http_loopback"] = {
        "blood_health": health,
        "blood_messages": messages,
        "blood_bridge_rss_mb": bridge_rss,
        "go_baseline_ref": GO_BASELINE_REF,
    }
    print(
        f"  Blood GET /api/health:           {health['rps']:8.0f} req/s  "
        f"p50={health['p50_us']:6.1f} us  p95={health['p95_us']:6.1f} us  p99={health['p99_us']:6.1f} us"
    )
    print(
        f"  Blood GET /api/messages?limit=50:{messages['rps']:8.0f} req/s  "
        f"p50={messages['p50_us']:6.1f} us  p95={messages['p95_us']:6.1f} us  p99={messages['p99_us']:6.1f} us"
    )
    if bridge_rss is not None:
        print(f"  Blood bridge --offline RSS:      {bridge_rss:.2f} MiB")
    print(
        f"  Go ref GET /api/health (c=1):    {GO_BASELINE_REF['health_rps_c1']:8.0f} req/s  "
        f"p50={GO_BASELINE_REF['health_p50_us_c1']:6.1f} us  p99={GO_BASELINE_REF['health_p99_us_c1']:6.1f} us  (nodial ref)"
    )
    print(
        f"  Go ref GET /api/messages (c=1):  {GO_BASELINE_REF['messages_rps_c1']:8.0f} req/s  "
        f"p50={GO_BASELINE_REF['messages_p50_us_c1']:6.1f} us  p99={GO_BASELINE_REF['messages_p99_us_c1']:6.1f} us  (nodial ref)"
    )

    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="whatsapp-mcp-blood parity & benchmark harness")
    parser.add_argument("--trials", type=int, default=30, help="Warm MCP trials per tool (default: 30)")
    parser.add_argument("--cold-runs", type=int, default=5, help="Cold-start runs per runtime (default: 5)")
    parser.add_argument("--skip-bench", action="store_true", help="Run Part A parity checks only")
    parser.add_argument("--json", type=Path, default=None, help="Optional path to write JSON report")
    args = parser.parse_args()

    if not BLOOD_BIN.exists():
        print(f"ERROR: Blood binary not found at {BLOOD_BIN}. Run `make build` first.", file=sys.stderr)
        return 1
    if not PY_BIN.exists():
        print(f"ERROR: Baseline Python venv not found at {PY_BIN}. Set WA_MCP_REF_REPO.", file=sys.stderr)
        return 1

    tmp = Path(tempfile.mkdtemp(prefix="wa-blood-bench-"))
    try:
        db10k_dir = tmp / "db10k"
        db10k_dir.mkdir()
        db10k_msg = db10k_dir / "messages.db"
        db10k_wa = db10k_dir / "whatsapp.db"
        print("Seeding synthetic 10k-row DB...")
        meta10k = seed_full_db(db10k_msg, db10k_wa, 10_000)

        parity = run_part_a(tmp, db10k_msg, db10k_wa, meta10k)
        passed = sum(1 for _, ok, _ in parity if ok)
        failed = len(parity) - passed
        print(f"\nParity summary: {passed}/{len(parity)} passed, {failed} failed")

        bench_report: dict[str, Any] = {}
        if not args.skip_bench:
            db100k_dir = tmp / "db100k"
            db100k_dir.mkdir()
            db100k_msg = db100k_dir / "messages.db"
            db100k_wa = db100k_dir / "whatsapp.db"
            print("\nSeeding synthetic 100k-row DB...")
            meta100k = seed_full_db(db100k_msg, db100k_wa, 100_000)
            bench_report = run_part_b(
                db10k_msg, db10k_wa, meta10k,
                db100k_msg, db100k_wa, meta100k,
                trials=args.trials,
                cold_runs=args.cold_runs,
            )

        if args.json:
            payload = {
                "parity": [{"name": n, "ok": ok, "detail": d} for n, ok, d in parity],
                "benchmarks": bench_report,
            }
            args.json.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
            print(f"\nWrote JSON report to {args.json}")

        return 0 if failed == 0 else 2
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
