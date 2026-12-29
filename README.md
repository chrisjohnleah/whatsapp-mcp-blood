# whatsapp-mcp-blood

Single-binary drop-in replacement for [`whatsapp-mcp`](https://github.com/verygoodplugins/whatsapp-mcp) written in [Blood](https://blood-lang.org) `0.0.20` with a thin Go `whatsmeow` `c-archive` engine for WhatsApp's Signal E2EE and Noise/WebSocket transport.

Replaces both the Go bridge (`whatsapp-bridge`) and the Python MCP server (`whatsapp-mcp-server` + `uv` + `.venv`) with one `24.51 MiB` binary. Keeps the existing `messages.db` and `whatsapp.db` files, so migrating from `lharries/whatsapp-mcp` or `verygoodplugins/whatsapp-mcp` requires no QR re-scan.

## Benchmarks

Measured on `darwin/arm64` (Apple Silicon) using `python3 bench/run_bench.py` (`make bench`) against deterministic synthetic WAL SQLite stores (50 chats: 40 DMs + 10 groups, `@lid` mappings, receipts, `invoice`, `café`/`CAFÉ`). No real `store/*.db` files or WhatsApp servers are touched.

### Runtime Footprint & Cold Start

| Metric | `whatsapp-mcp-blood` | Baseline (`whatsapp-mcp`) | Delta |
|---|---:|---:|---:|
| Runtime disk footprint | **24.51 MiB** (single binary) | 89.67 MiB (Go 24.31 + Python `.venv` 65.36) | **3.66× smaller** |
| MCP cold start (`initialize` + `tools/list`, 5-run p50) | **18.01 ms** (`serve --offline`) / **34.40 ms** (`mcp --offline`) | 262.47 ms (`.venv/bin/python`) / 383.01 ms (`uv run`) | **7.6–21.3× faster** |
| Cold-start peak RSS | **19.05 MiB** (`mcp`) / **20.09 MiB** (`serve`) | 65.97 MiB (`.venv`) / 66.50 MiB (`uv run`) | **3.3–3.5× lower** |

### Warm MCP Stdio Tool Latency (30 trials, p50 / p95 / p99 in ms)

#### 10,000 messages (`3.37 MiB` DB)

| Tool | Blood (ms) | Python (ms) | Speedup |
|---|---:|---:|---:|
| `list_chats(limit=50)` | **0.32 / 0.45 / 0.46** | 4.66 / 48.22 / 76.49 | **14.6×** |
| `list_messages(limit=50, include_context=False)` | **0.40 / 0.55 / 0.64** | 62.97 / 126.59 / 171.67 | **157.8×** |
| `list_messages(query="invoice")` | **1.66 / 1.94 / 2.07** | 214.46 / 717.59 / 2011.40 | **128.8×** |
| `list_messages(query="café")`* | **3.41 / 3.86 / 4.01** | 17.87 / 49.36 / 124.59 | **5.2×** |
| `search_contacts("Alice")` | **0.18 / 0.48 / 0.70** | 5.48 / 69.01 / 153.90 | **30.1×** |
| `get_message_context(MSG005000, 5, 5)` | **0.21 / 0.31 / 0.46** | 17.99 / 213.20 / 274.55 | **87.7×** |
| Loaded RSS | **24.56 MiB** | 72.36 MiB | **2.9× lower** |

#### 100,000 messages (`31.31 MiB` DB)

| Tool | Blood (ms) | Python (ms) | Speedup |
|---|---:|---:|---:|
| `list_chats(limit=50)` | **0.31 / 0.42 / 0.46** | 4.73 / 70.44 / 178.87 | **15.0×** |
| `list_messages(limit=50, include_context=False)` | **0.34 / 0.42 / 0.43** | 134.23 / 396.98 / 1365.73 | **390.3×** |
| `list_messages(query="invoice")` | **2.28 / 2.67 / 2.74** | 92.79 / 279.57 / 457.90 | **40.7×** |
| `list_messages(query="café")`* | **3.93 / 4.38 / 4.57** | 49.52 / 112.88 / 1237.32 | **12.6×** |
| `search_contacts("Alice")` | **0.15 / 0.36 / 0.40** | 3.96 / 35.29 / 110.54 | **25.8×** |
| `get_message_context(MSG050000, 5, 5)` | **0.17 / 0.23 / 0.28** | 14.37 / 241.85 / 302.31 | **84.6×** |
| Loaded RSS | **26.84 MiB** | 72.58 MiB | **2.7× lower** |

\* `list_messages(query="café")` uses full Unicode case folding in Blood (matching both `café` and `CAFÉ`), whereas Python relies on SQLite `LIKE`, which only folds ASCII.

> **100k scaling:** Indexed reads (`list_chats`, `list_messages`, `get_message_context`) stay flat at `0.17–0.34 ms` from 10k to 100k rows via single-table `bsqlite` trimmed index scans (`idx_messages_timestamp`, `idx_messages_chat_ts`, PK `id`), prepared per-chat lookups, and bounded keyset-batched streaming text search—keeping loaded RSS flat at `26.84 MiB` on 100k rows.

### HTTP Loopback Keep-Alive (c=1, 10k DB)

| Endpoint | Blood `bridge --offline` | Go `whatsapp-bridge` (nodial ref)* |
|---|---:|---:|
| `GET /api/health` | 8,930 req/s (p50 100.3 µs, p95 203.7 µs, p99 338.2 µs) | 18,477 req/s (p50 48.3 µs, p99 127.0 µs) |
| `GET /api/messages?limit=50` | **4,251 req/s** (p50 **203.3 µs**, p95 390.0 µs, p99 **485.3 µs**) | 3,329 req/s (p50 279.5 µs, p99 579.0 µs) |
| Idle / loaded RSS | 21.34 MiB | 20.50 MiB |

\* The shipped Go bridge binary always dials WhatsApp and opens `./store/*.db`, so Go HTTP numbers are reference figures measured earlier on the same machine against a nodial copy of `whatsapp-bridge` on a synthetic 10k-row WAL DB.

### Parity Verification

`make bench` runs 19 automated checks against the live compiled binary and the baseline Python server. Current result: **19/19 passed, 0 failed**.

- Legacy `lharries/whatsapp-mcp` schema migration preserves all rows and adds new columns, `receipts`/`calls` tables, and indexes.
- MCP `tools/list` matches the Python server in the `chrisjohnleah/whatsapp-mcp` fork: 22 default tools, 24 with `WA_ALLOW_OWN_MESSAGE_CHANGES=1`. Upstream's list differs.
- `make mcp-compare` runs that Python server beside this one and compares every reply over stdio, http and sse; `make old-suite` runs its tests against this binary.
- MCP `tools/call` parity passes for `list_chats`, `list_messages`, `list_messages(query="invoice")`, `list_messages(query="café")`, `search_contacts`, `get_contact` (phone & LID), `get_message_context`, and `get_last_interaction`.
- HTTP REST checks pass for `401` unauth, `403` bad `Host`, `200` `/api/health`, `200` `/api/connection` (`Cache-Control: no-store`), `POST`/`GET /api/typing`, `403` internal-protocol block on `POST /api/send`, and `200` `GET /api/messages`.

Three intentional improvements over the Python baseline are tested and called out explicitly:
1. `list_messages(query="café")` performs full Unicode case folding (finds both `café` and `CAFÉ`; SQLite `LIKE` misses `CAFÉ`).
2. `get_contact(lid)` resolves `@lid` via `whatsmeow_lid_map` to the canonical phone JID while keeping `lid` populated and setting `resolved: true`.
3. `get_message_context` returns `before` in chronological order (oldest → newest) instead of Python's newest → oldest order.

Reproduce everything with:

```bash
make bench
# or parity checks only:
python3 bench/run_bench.py --skip-bench
# optional JSON output:
python3 bench/run_bench.py --json /tmp/wa-blood-bench.json
```

## Architecture

- **Pure Blood (`*.blood`):** MCP JSON-RPC 2.0 stdio server (`mcp_server.blood`), HTTP REST server and auth middleware (`http_api.blood`), SQLite store and legacy schema migration (`store.blood` via `bsqlite`), outbound webhooks (`webhook.blood`), config/token handling (`config.blood`), and unified wiring/event loop (`bridge_wiring.blood`, `main.blood`).
- **Thin Go `c-archive` (`native/wa_engine/`):** Wraps `go.mau.fi/whatsmeow` so Signal E2EE, Noise handshake, WebSocket transport, protobufs, media crypto, and QR pairing stay on an audited upstream library instead of being reimplemented in pre-1.0 Blood. Linked statically via 7 C-ABI symbols (`wa_engine_init`, `wa_engine_start`, `wa_engine_stop`, `wa_engine_status`, `wa_engine_call`, `wa_engine_poll_event`, `wa_engine_free`).

No separate Python interpreter, `uv`, or `.venv` is needed at runtime. `libwa_engine.a` is a build-time artifact linked directly into `whatsapp-mcp-blood`.

## Migrating from `lharries/whatsapp-mcp` or `verygoodplugins/whatsapp-mcp`

1. Stop the existing Go bridge and Python MCP server.
2. Point `WHATSAPP_DB_PATH` and `WHATSMEOW_DB_PATH` at your existing `messages.db` and `whatsapp.db` (keep the same `.bridge-token` beside `whatsapp.db` if you use separate `bridge` + `mcp` processes).
3. Start `whatsapp-mcp-blood serve` (unified single process) or `whatsapp-mcp-blood bridge` + `whatsapp-mcp-blood mcp`.

No QR re-scan is needed because `whatsmeow` reads your existing `whatsapp.db` session directly. On first write open (`bridge` or `serve`), `open_and_migrate()` runs non-destructive additive migrations on `messages.db`:

- Adds missing `chats` columns: `ephemeral_expiration`, `ephemeral_setting_timestamp`, `last_read_time`
- Adds missing `messages` columns: `deleted_at`, `quoted_message_id`, `edited_at`, `original_content`
- Creates `receipts` and `calls` tables if absent
- Creates `idx_messages_chat_ts`, `idx_messages_timestamp`, `idx_receipts_msg`, `idx_calls_chat`, `idx_calls_timestamp`
- Switches `messages.db` to `WAL` mode (`synchronous=NORMAL`, `foreign_keys=ON`)

`mcp` mode opens `messages.db` read-only and never modifies or creates an empty database file.

## Quickstart

### Prerequisites

- Blood `0.0.20` (`blood` on `PATH`)
- Go `1.26+` with CGO enabled (to build `native/wa_engine/libwa_engine.a`)
- Python 3 (only if running `make bench`)

### Build & Test

```bash
make build   # builds native/wa_engine/libwa_engine.a + whatsapp-mcp-blood
make test    # runs blood test
make process-test   # real processes against `bridge --offline`: locked database, slow sends
make release-check  # every suite, before a release: about 6 minutes; needs the Python server, ffmpeg and Go
make check   # type/effect check
```

### CLI Modes

```bash
# HTTP REST bridge (+ embedded whatsmeow engine); run one, as a background service
WHATSAPP_DB_PATH=/path/to/store/messages.db \
WHATSMEOW_DB_PATH=/path/to/store/whatsapp.db \
./whatsapp-mcp-blood bridge

# MCP server, one per client (read-only SQLite + HTTP calls to the bridge)
./whatsapp-mcp-blood mcp

# Single process for a single client: MCP stdio + engine. No REST API, and it
# holds the session lock, so a second client cannot start beside it.
./whatsapp-mcp-blood serve

# Add --offline (or WA_OFFLINE_MOCK=1) to any mode for local testing without WhatsApp
./whatsapp-mcp-blood serve --offline
./whatsapp-mcp-blood bridge --offline
./whatsapp-mcp-blood mcp --offline
```

### MCP Client Config (Claude Desktop / Cursor)

Start `whatsapp-mcp-blood bridge` as a background service, then point each client at `mcp`
(set `WHATSAPP_API_URL` if the bridge is not on `http://localhost:8080/api`):

```json
{
  "mcpServers": {
    "whatsapp": {
      "command": "/absolute/path/to/whatsapp-mcp-blood",
      "args": ["mcp"],
      "env": {
        "WHATSAPP_DB_PATH": "/absolute/path/to/store/messages.db",
        "WHATSMEOW_DB_PATH": "/absolute/path/to/store/whatsapp.db"
      }
    }
  }
}
```

With one client only, `"args": ["serve"]` runs both in that process and needs no background service.

## Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `WHATSAPP_DB_PATH` | `../whatsapp-bridge/store/messages.db` | Path to `messages.db` |
| `WHATSMEOW_DB_PATH` | `../whatsapp-bridge/store/whatsapp.db` | Path to `whatsapp.db` (session, LID map, contacts) |
| `WHATSAPP_API_URL` | `http://localhost:8080/api` | Bridge REST endpoint used by `mcp` mode |
| `WHATSAPP_BRIDGE_PORT` | `8080` | Bind port for `bridge` mode (`127.0.0.1` only) |
| `WHATSAPP_BRIDGE_TOKEN` | `.bridge-token` beside `WHATSMEOW_DB_PATH` | Bearer token for bridge REST auth (auto-generated mode `0600` if missing; env override must be ≥ 16 chars) |
| `WHATSAPP_MEDIA_ROOTS` | `~/.local/share/whatsapp-mcp/outbox` | Colon-separated directories allowed for outbound `media_path` |
| `WHATSAPP_DEVICE_NAME` | `whatsmeow` | Linked-device label (pair time only) |
| `WEBHOOK_URL` | `http://localhost:8769/whatsapp/webhook` | Legacy AutoHub outbound webhook POST URL (`X-Bridge-Token` header sent only when explicitly set) |
| `WEBHOOK_ENABLED` | `true` | Set to `false` to disable legacy AutoHub outbound webhooks |
| `WHATSAPP_WEBHOOK_URL` | unset (off) | Opt-in outbound JSON webhook URL for incoming messages (disabled when unset; never sends `X-Bridge-Token`) |
| `WHATSAPP_WEBHOOK_SECRET` | unset | Optional HMAC-SHA256 signing secret for `WHATSAPP_WEBHOOK_URL` (`X-Webhook-Signature: sha256=<hex>`) |
| `WHATSAPP_WEBHOOK_INCLUDE_SELF` | `false` | Set to `true` to also send `is_from_me: true` messages to `WHATSAPP_WEBHOOK_URL` |
| `WHATSAPP_AUTO_DOWNLOAD_MEDIA` | `true` | Automatically download incoming media |
| `FORWARD_SELF` | `true` | Forward self-sent messages to legacy `WEBHOOK_URL` |
| `WA_ALLOW_OWN_MESSAGE_CHANGES` | `false` | Set to `1` to expose `edit_message` and `delete_message` (24 tools vs 22 default) |
| `WA_OFFLINE_MOCK` | `false` | Same as `--offline`: use mock connected engine instead of `whatsmeow` |
| `WA_MOCK_EVENTS_DIR`, `WA_MOCK_SEND_LOG`, `WA_MOCK_DELAY_MS` | unset | `bridge --offline` only: feed engine events from files, log sends, slow sends and downloads (tests) |
| `WHATSAPP_MCP_TRANSPORT` | `stdio` | `mcp` mode: `stdio`, `http` (streamable HTTP on `/mcp`) or `sse` |
| `WHATSAPP_MCP_HOST` | `127.0.0.1` | Where `http` and `sse` listen (IPv4 or `localhost`) |
| `WHATSAPP_MCP_PORT` | `8000` | Port for `http` and `sse` |
| `WHATSAPP_PARENT_WATCHDOG_S` | `30` | How often stdio `mcp` checks its parent is still there |

### Outbound Message Webhooks (`WHATSAPP_WEBHOOK_URL`)

The bridge supports opt-in JSON webhooks for new WhatsApp messages so an external consumer (such as a Grok Bot webhook routine) can wake on incoming messages instead of polling.

This builds on the existing async webhook queue (`webhook.blood` and `post_webhooks` in `bridge_wiring.blood`) while keeping the legacy AutoHub webhook (`WEBHOOK_URL` / `WEBHOOK_ENABLED` / `FORWARD_SELF`) completely unchanged.

#### Configuration

- `WHATSAPP_WEBHOOK_URL` (unset by default): Target HTTP/HTTPS URL to POST JSON payloads to. When unset or blank, the feature is disabled and bridge behaviour is unchanged. Never attaches `X-Bridge-Token`.
- `WHATSAPP_WEBHOOK_SECRET` (optional, unset by default): Shared secret used to sign the exact raw UTF-8 request body with HMAC-SHA256. Never logged.
- `WHATSAPP_WEBHOOK_INCLUDE_SELF` (optional, default `false`): Self-sent (`is_from_me: true`) messages are **skipped by default** so automated responders do not wake on their own replies. Set `WHATSAPP_WEBHOOK_INCLUDE_SELF=true` to include them (they are always flagged with `"is_from_me": true`).

To point the bridge at a webhook URL (for example a Grok Bot webhook routine):

```bash
WHATSAPP_WEBHOOK_URL="https://hooks.example.com/your-routine-endpoint" \
WHATSAPP_WEBHOOK_SECRET="your-shared-secret" \
WEBHOOK_ENABLED=false \
./whatsapp-mcp-blood bridge
```

(If you also run AutoHub on `WEBHOOK_URL`, omit `WEBHOOK_ENABLED=false`; both targets share the same background queue.)

#### Delivery Behaviour

- **Async & non-blocking:** Dispatched from the bridge's background webhook queue (`WEBHOOK_QUEUE = 1000`), never blocking WhatsApp event intake or SQLite persistence.
- **Short timeout & bounded retry:** 5-second timeout per attempt (`connect`, `headers`, `idle`, `total`), up to 3 total attempts with exponential backoff (`250 ms`, `500 ms`) on network/timeout errors, HTTP `429`, and HTTP `5xx`. Non-retryable `4xx` responses stop after 1 attempt. HTTP `3xx` redirects are never followed.
- **Safe failure logging:** Failed deliveries log only the message ID, attempt count, and sanitized reason to `stderr` — never the secret, signature, or raw URL credentials/query parameters.
- **Event filtering:** Sends live text and media messages (including captionless audio, images, videos, documents, and stickers). Skips status broadcasts (`status@broadcast`), typing indicators, reactions, edits, revokes, empty protocol traffic, and history sync backfills.

#### Headers

| Header | Presence | Value |
|---|---|---|
| `Content-Type` | Always | `application/json` |
| `X-Webhook-Event` | Always | `message` |
| `X-Webhook-Timestamp` | Always | Unix timestamp in seconds when the delivery attempt was sent (e.g. `1798106405`) |
| `X-Webhook-Signature` | Only when `WHATSAPP_WEBHOOK_SECRET` is set | `sha256=<64-char lowercase hex HMAC-SHA256 of raw UTF-8 body>` |

#### Payload Example

```json
{
  "event": "message",
  "version": 1,
  "chat_jid": "447700900111@s.whatsapp.net",
  "chat_name": "Alice Smith",
  "sender_jid": "447700900111@s.whatsapp.net",
  "sender_phone": "447700900111",
  "sender_name": "Alice Smith",
  "message_id": "3EB0MSG1",
  "timestamp": "2026-12-24T10:00:00Z",
  "timestamp_unix": 1798106400,
  "text": "Hello from WhatsApp",
  "media_type": null,
  "is_from_me": false
}
```

- `media_type` is `null` for text-only messages, or `"image"`, `"video"`, `"audio"`, `"document"`, `"sticker"` for media messages.
- `sender_phone` is `""` when WhatsApp only supplied an unmapped `@lid` identifier; mapped LIDs resolve to their canonical phone JID and number.

#### Signature Verification Example

Verify `X-Webhook-Signature` against the **exact raw request body bytes** using a constant-time comparison. For replay protection, you can also check `X-Webhook-Timestamp` and the signed `timestamp_unix` field in the JSON body against the current time (for example rejecting deliveries older than 5 minutes):

```python
import hashlib
import hmac
import time

def verify_whatsapp_webhook(secret: str, raw_body: bytes, sig_header: str, ts_header: str, max_age_s: int = 300) -> bool:
    if not sig_header.startswith("sha256="):
        return False
    expected = "sha256=" + hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, sig_header):
        return False
    try:
        if abs(int(time.time()) - int(ts_header)) > max_age_s:
            return False
    except ValueError:
        return False
    return True
```

```javascript
import crypto from "node:crypto";

export function verifyWhatsAppWebhook(secret, rawBody, sigHeader, tsHeader, maxAgeSec = 300) {
  if (!sigHeader?.startsWith("sha256=")) return false;
  const expected = "sha256=" + crypto.createHmac("sha256", secret).update(rawBody).digest("hex");
  const a = Buffer.from(expected, "utf8");
  const b = Buffer.from(sigHeader, "utf8");
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return false;
  const ts = Number(tsHeader);
  if (!Number.isFinite(ts) || Math.abs(Math.floor(Date.now() / 1000) - ts) > maxAgeSec) return false;
  return true;
}
```

### Events the database will not take

A write that fails (usually another process holding the lock) is held in `<WHATSAPP_DB_PATH>.pending`
and saved, in order, once the database takes it. Rows the database can never take go to
`<WHATSAPP_DB_PATH>.failed`, which nothing deletes. Both hold message data and are created `0600`.
The webhook does not wait for any of this. Webhooks are posted from their own queue (10s limit
each, 1000 waiting), so a receiver that hangs cannot hold events up.

On SIGTERM (or Ctrl-C) the bridge disconnects from WhatsApp, saves what the engine had already
taken (to the database, then after 5s to the pending file) and exits, inside launchd's 20s.

### One bridge per session

`bridge` and `serve` hold `.bridge.lock` beside `whatsapp.db` while they run (the same lock the
Go bridge takes), and `bridge` also checks its port is free before connecting. A second copy
stops there: two on one session knock each other off WhatsApp.

## MCP Tools (24 Total: 22 Default + 2 Opt-In)

**SQLite reads (10):**
`search_contacts`, `get_contact`, `list_messages`, `list_chats`, `get_chat`, `get_direct_chat_by_contact`, `get_contact_chats`, `get_last_interaction`, `get_message_context`, `get_message_receipts`

**Actions & media (12):**
`send_message`, `send_file`, `send_audio_message`, `send_reaction`, `create_group`, `update_group_participants`, `set_group_name`, `mark_as_read`, `download_media`, `get_typing_state`, `view_media`, `transcribe_audio`

**Opt-in own-message changes (`WA_ALLOW_OWN_MESSAGE_CHANGES=1`, 2):**
`edit_message`, `delete_message`

## REST API Routes (15 Upstream + 1 Read Extension)

All routes enforce a loopback `Host` allow-list (`403`) and constant-time `Authorization: Bearer <token>` auth (`401`).

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/health` | Connection and pairing status (`200` connected, `503` disconnected) |
| `GET` | `/api/connection` | Detailed connection/QR snapshot (`Cache-Control: no-store`) |
| `POST` | `/api/connection/reconnect` | Trigger reconnect |
| `POST` | `/api/send` | Send text/media (blocks internal-protocol footers with `403`) |
| `POST` | `/api/mark-read` | Mark inbound messages as read and advance `last_read_time` |
| `POST` | `/api/react` | Send or remove a reaction |
| `POST` | `/api/download` | Download media for a stored message |
| `GET` | `/api/typing` | List active inbound typing indicators (30s TTL) |
| `POST` | `/api/typing` | Send outbound typing indicator |
| `POST` | `/api/history` | Request on-demand history sync anchored on oldest stored message |
| `POST` | `/api/edit` | Edit an own sent text message (15-minute window) |
| `POST` | `/api/revoke` | Delete an own sent message for everyone (48-hour window) |
| `POST` | `/api/group-profile` | Fetch group profile picture anchored on a human group message |
| `POST` | `/api/group/create` | Create a WhatsApp group |
| `POST` | `/api/group/participants` | Add, remove, promote, or demote group participants |
| `POST` | `/api/group/name` | Rename a WhatsApp group |
| `GET` | `/api/messages` | *(Extension)* Read stored messages with `chat_jid`, `query`, `limit`, `page` |

## License & Credits

MIT License — see [LICENSE](./LICENSE).

Built on the schema, MCP tool contract, and REST API established by:
- [`lharries/whatsapp-mcp`](https://github.com/lharries/whatsapp-mcp) — original WhatsApp MCP server & bridge (MIT, Copyright © 2025 Luke Harries)
- [`verygoodplugins/whatsapp-mcp`](https://github.com/verygoodplugins/whatsapp-mcp) — extended REST API, receipts/edits/revokes, typing indicators, and security hardening (MIT, Copyright © 2026 Very Good Plugins)
- [`go.mau.fi/whatsmeow`](https://github.com/tulir/whatsmeow) — Go WhatsApp Web multidevice library
