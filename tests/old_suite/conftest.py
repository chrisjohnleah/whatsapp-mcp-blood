"""Sends the Python server's own tests to this server's binary.

`run.py` copies this beside a copy of those tests. Each tool function of
`whatsapp` is replaced by one that calls the binary over stdio; the binary's
bridge calls come back to whatever fake `requests.post` or `get` the test set.
"""

import http.server
import inspect
import json
import os
import sqlite3
import subprocess
import threading
import types
import urllib.parse

import main  # noqa: F401  (binds the Python originals before they are replaced)
import pytest
import requests
import whatsapp

BIN = os.environ["NEW_BIN"]
REAL = (requests.post, requests.get)
ACTIONS = {"send_message", "send_file", "send_audio_message", "send_reaction", "create_group",
           "update_group_participants", "set_group_name", "edit_message", "delete_message", "mark_as_read",
           "download_media"}


# Tests that are expected to fail against this server, and why. Strict: one that
# starts passing fails the run, so that the list stays true.
_GUARD = "replaces Python's internal worker guard; tests/mcp_parity_test.py covers exit 3"
_AUDIO = "fakes the conversion with a file outside the media folders, which are enforced here"
EXPECTED_FAILURES = {
    "test_bridge_auth.py::test_send_message_blocks_when_worker_guard_refuses": _GUARD,
    "test_bridge_auth.py::test_send_file_blocks_when_worker_guard_refuses": _GUARD,
    "test_message_receipts.py::test_each_reader_has_delivered_and_read_times": "patches Python's own name lookup",
    "test_own_message_changes.py::test_edit_posts_signed_text_to_the_bridge":
        "stale: fails on Python too unless WA_STAFF_SIGNOFF=1",
    "test_send_audio_cleanup.py::test_send_audio_removes_converted_temp_file[200-True]": _AUDIO,
    "test_send_audio_cleanup.py::test_send_audio_removes_converted_temp_file_after_request_exception": _AUDIO,
}


def pytest_collection_modifyitems(items):
    for item in items:
        why = EXPECTED_FAILURES.get(item.nodeid.split("/")[-1])
        if why:
            item.add_marker(pytest.mark.xfail(reason=why, strict=True))


class Relay(http.server.BaseHTTPRequestHandler):
    """The bridge, as far as the binary can tell."""

    def log_message(self, *args):
        pass

    def do_POST(self):
        self.relay("POST")

    def do_GET(self):
        self.relay("GET")

    def relay(self, method):
        raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        fake = whatsapp.requests.post if method == "POST" else whatsapp.requests.get
        headers = {"Authorization": self.headers.get("Authorization")} if self.headers.get("Authorization") else {}
        if fake in REAL:
            status, text = 599, "no fake bridge in this test"
        else:
            try:
                url = whatsapp.WHATSAPP_API_BASE_URL + self.path[4:]
                if method == "POST":
                    wanted = {"json": json.loads(raw), "headers": headers, "timeout": 60}
                else:
                    query = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
                    url = url.split("?")[0]
                    wanted = {"headers": headers, "params": query or None, "timeout": 5}
                accepted = inspect.signature(fake).parameters
                if not any(p.kind == p.VAR_KEYWORD for p in accepted.values()):
                    wanted = {k: v for k, v in wanted.items() if k in accepted}
                response = fake(url, **wanted)
                status = response.status_code
                try:
                    text = json.dumps(response.json())
                except Exception:
                    text = str(getattr(response, "text", ""))
            except requests.RequestException:
                self.close_connection = True
                return
            except Exception as error:
                self.server.errors.append(error)
                status, text = 598, "the test's fake raised"
        data = text.encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def rpc(tool, arguments):
    with open(os.environ["RPCLOG"], "a") as log:
        log.write(os.environ.get("PYTEST_CURRENT_TEST", "?").split(" ")[0] + "\t" + tool + "\n")
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Relay)
    server.errors = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    env = dict(os.environ, WHATSAPP_API_URL=f"http://127.0.0.1:{server.server_port}/api",
               WHATSAPP_DB_PATH=str(whatsapp.MESSAGES_DB_PATH), WHATSMEOW_DB_PATH=str(whatsapp.WHATSMEOW_DB_PATH),
               HW_OUTBOUND_GUARD="/nonexistent")
    if os.environ.get("SHIM_SEND_HOOK"):
        env["WHATSAPP_SEND_HOOK"] = os.environ["SHIM_SEND_HOOK"]
    # A test that only fakes the bridge has no database; an empty one stands in.
    if not os.path.exists(env["WHATSAPP_DB_PATH"]) and (tool in ACTIONS or tool == "get_typing_state"):
        env["WHATSAPP_DB_PATH"] = os.environ["FAKE_DB"]
    messages = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
         "params": {"name": tool, "arguments": {k: v for k, v in arguments.items() if v is not None}}},
    ]
    try:
        done = subprocess.run([BIN, "mcp"], input="".join(json.dumps(m) + "\n" for m in messages), env=env,
                              capture_output=True, text=True, timeout=60)
    finally:
        server.shutdown()
        server.server_close()
    if server.errors:
        raise server.errors[0]
    replies = [r for r in map(json.loads, done.stdout.splitlines()) if r.get("id") == 2]
    if not replies:
        raise sqlite3.OperationalError("server exited: " + done.stderr[-200:])
    if "error" in replies[0]:
        raise RuntimeError(replies[0]["error"]["message"])
    result = replies[0]["result"]
    text = result["content"][0].get("text", "") if result.get("content") else ""
    if result.get("isError") and tool not in ACTIONS:
        # What the old `main` wrapper made of the library's own answer, undone.
        if "Input should be a valid dictionary" in text and "input_value=None" in text:
            return None
        if "WhatsApp messages database not found" in text:
            raise FileNotFoundError(text)
        raise ValueError(text)
    structured = result.get("structuredContent")
    if structured is not None:
        return structured["result"] if list(structured) == ["result"] else structured
    try:
        return json.loads(text)
    except ValueError:
        return {"success": False, "message": text} if tool in ACTIONS else text


def whole(tool, names):
    return lambda *args, **named: rpc(tool, dict(dict(zip(names, args)), **named))


def outcome(tool, names):
    """The send functions answer (success, message)."""

    def send(*args, **named):
        reply = whole(tool, names)(*args, **named)
        return bool(reply.get("success", reply.get("ok", False))), reply.get("message", "")

    return send


def group(tool, names):
    """The group functions answer (success, message, data)."""

    def change(*args, **named):
        reply = dict(whole(tool, names)(*args, **named))
        return bool(reply.pop("success", False)), reply.pop("message", ""), reply

    return change


def message(row):
    return types.SimpleNamespace(**row, sender=row.get("sender_jid"))


def context(message_id, before=5, after=5):
    found = rpc("get_message_context", {"message_id": message_id, "before": before, "after": after})
    if found is None:
        raise ValueError(f"Message with ID {message_id} not found")
    return types.SimpleNamespace(message=message(found["message"]), before=[message(r) for r in found["before"]],
                                 after=[message(r) for r in found["after"]])


REPLACED = {
    "list_messages": whole("list_messages", ["after", "before", "sender_phone_number", "chat_jid", "query", "limit",
                                             "page", "include_context", "context_before", "context_after", "sort_by"]),
    "list_chats": whole("list_chats", ["query", "limit", "page", "include_last_message", "sort_by"]),
    "get_chat": whole("get_chat", ["chat_jid", "include_last_message"]),
    "get_direct_chat_by_contact": whole("get_direct_chat_by_contact", ["sender_phone_number"]),
    "get_contact_chats": whole("get_contact_chats", ["jid", "limit", "page"]),
    "get_last_interaction": whole("get_last_interaction", ["jid"]),
    "search_contacts": whole("search_contacts", ["query"]),
    "get_message_context": context,
    "get_message_receipts": lambda message_id, chat_jid=None: rpc(
        "get_message_receipts", {"message_id": message_id, "chat_jid": chat_jid})["receipts"],
    "send_message": outcome("send_message", ["recipient", "message", "quoted_message_id", "quoted_sender_jid",
                                             "quoted_content", "mentions"]),
    "send_file": outcome("send_file", ["recipient", "media_path", "caption", "quoted_message_id",
                                       "quoted_sender_jid"]),
    "send_audio_message": outcome("send_audio_message", ["recipient", "media_path", "quoted_message_id",
                                                         "quoted_sender_jid"]),
    "send_reaction": outcome("send_reaction", ["recipient", "message_id", "emoji", "from_me", "sender_jid"]),
    "edit_message": outcome("edit_message", ["chat_jid", "message_id", "new_text"]),
    "delete_message": outcome("delete_message", ["chat_jid", "message_id"]),
    "mark_as_read": outcome("mark_as_read", ["chat_jid", "message_id", "message_ids", "sender_jid", "timestamp"]),
    "get_typing_state": lambda chat_jid=None: rpc("get_typing_state", {"chat_jid": chat_jid})["typing"],
    "create_group": group("create_group", ["name", "participants"]),
    "update_group_participants": group("update_group_participants", ["group_jid", "action", "participants"]),
    "set_group_name": group("set_group_name", ["group_jid", "name"]),
}
for name in REPLACED:
    assert hasattr(whatsapp, name), name


@pytest.fixture(autouse=True)
def redirect(monkeypatch):
    # Set for each test, because a test may reload the module.
    for name, function in REPLACED.items():
        monkeypatch.setattr(whatsapp, name, function)
