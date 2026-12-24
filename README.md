# whatsapp-mcp-blood

Single-binary drop-in replacement for [`whatsapp-mcp`](https://github.com/verygoodplugins/whatsapp-mcp) written in [Blood](https://blood-lang.org) `0.0.20` with a thin Go `whatsmeow` `c-archive` engine for WhatsApp's Signal E2EE and Noise/WebSocket transport.

Replaces both the Go bridge (`whatsapp-bridge`) and the Python MCP server (`whatsapp-mcp-server` + `uv` + `.venv`) with one `24.44 MiB` binary. Keeps the existing `messages.db` and `whatsapp.db` files, so migrating from `lharries/whatsapp-mcp` or `verygoodplugins/whatsapp-mcp` requires no QR re-scan.

## Benchmarks

Measured on `darwin/arm64` (Apple Silicon) using `python3 bench/run_bench.py` (`make bench`) against deterministic synthetic WAL SQLite stores (50 chats: 40 DMs + 10 groups, `@lid` mappings, receipts, `invoice`, `café`/`CAFÉ`). No real `store/*.db` files or WhatsApp servers are touched.

### Runtime Footprint & Cold Start

| Metric | `whatsapp-mcp-blood` | Baseline (`whatsapp-mcp`) | Delta |
|---|---:|---:|---:|
| Runtime disk footprint | **24.44 MiB** (single binary) | 89.67 MiB (Go 24.31 + Python `.venv` 65.36) | **3.67× smaller** |
| MCP cold start (`initialize` + `tools/list`, 5-run p50) | **15.18 ms** (`serve --offline`) / **16.20 ms** (`mcp --offline`) | 410.95 ms (`.venv/bin/python`) / 349.12 ms (`uv run`) | **21.6–27.1× faster** |
| Cold-start peak RSS | **19.20 MiB** (`mcp`) / **20.20 MiB** (`serve`) | 66.56 MiB (`.venv`) / 66.59 MiB (`uv run`) | **3.3–3.5× lower** |

### Warm MCP Stdio Tool Latency (30 trials, p50 / p95 / p99 in ms)

#### 10,000 messages (`3.37 MiB` DB)

| Tool | Blood (ms) | Python (ms) | Speedup |
|---|---:|---:|---:|
| `list_chats(limit=50)` | 1.84 / 2.00 / 2.03 | 3.73 / 7.49 / 14.53 | **2.0×** |
| `list_messages(limit=50, include_context=False)` | 6.65 / 7.21 / 7.49 | 22.56 / 60.10 / 67.30 | **3.4×** |
| `list_messages(query="invoice")` | 5.04 / 5.50 / 5.64 | 48.64 / 85.59 / 95.25 | **9.6×** |
| `list_messages(query="café")`* | 8.95 / 9.50 / 9.58 | 14.20 / 21.57 / 27.87 | **1.6×** |
| `search_contacts("Alice")` | 0.09 / 0.17 / 0.19 | 3.37 / 10.95 / 15.81 | **35.7×** |
| `get_message_context(MSG005000, 5, 5)` | 5.42 / 5.76 / 5.82 | 10.66 / 38.35 / 50.05 | **2.0×** |
| Loaded RSS | **38.47 MiB** | 71.91 MiB | **1.9× lower** |

#### 100,000 messages (`31.31 MiB` DB)

| Tool | Blood (ms) | Python (ms) | Speedup |
|---|---:|---:|---:|
| `list_chats(limit=50)` | 17.68 / 19.30 / 20.77 | 4.01 / 33.57 / 106.71 | 0.2× |
| `list_messages(limit=50, include_context=False)` | 66.42 / 69.56 / 69.64 | 86.29 / 125.37 / 129.47 | **1.3×** |
| `list_messages(query="invoice")` | 47.59 / 50.52 / 57.69 | 76.98 / 130.49 / 140.60 | **1.6×** |
| `list_messages(query="café")`* | 92.01 / 94.82 / 95.32 | 42.46 / 52.53 / 57.88 | 0.5× |
| `search_contacts("Alice")` | 0.13 / 0.23 / 0.25 | 5.21 / 19.02 / 31.60 | **40.8×** |
| `get_message_context(MSG050000, 5, 5)` | 66.63 / 70.25 / 70.76 | 16.38 / 63.14 / 117.13 | 0.2× |
| Loaded RSS | 516.11 MiB | **72.14 MiB** | 0.1× |

\* `list_messages(query="café")` uses full Unicode case folding in Blood (matching both `café` and `CAFÉ`), whereas Python relies on SQLite `LIKE`, which only folds ASCII.

> **Known 100k scaling note:** Blood's pure-Blood `bsqlite` queries currently scale linearly with row count on `ORDER BY` joins and unindexed lookups (10k → 100k is ~10×), and loaded RSS grows to 516 MiB during repeated 100k-row scans (especially the unbounded Unicode query path). For databases under ~10k–30k rows, Blood is faster across every tool and uses roughly half the RAM; optimizing `bsqlite` index scans and streaming Unicode filtering is the main follow-up for large histories.

### HTTP Loopback Keep-Alive (c=1, 10k DB)

| Endpoint | Blood `bridge --offline` | Go `whatsapp-bridge` (nodial ref)* |
|---|---:|---:|
| `GET /api/health` | 9,680 req/s (p50 92.3 µs, p95 185.6 µs, p99 233.6 µs) | 18,477 req/s (p50 48.3 µs, p99 127.0 µs) |
| `GET /api/messages?limit=50` | 135 req/s (p50 7.32 ms, p95 8.18 ms, p99 8.52 ms) | 3,329 req/s (p50 279.5 µs, p99 579.0 µs) |
| Idle / loaded RSS | 23.38 MiB | 20.50 MiB |

\* The shipped Go bridge binary always dials WhatsApp and opens `./store/*.db`, so Go HTTP numbers are reference figures measured earlier on the same machine against a nodial copy of `whatsapp-bridge` on a synthetic 10k-row WAL DB.

### Parity Verification

`make bench` runs 19 automated checks against the live compiled binary and the baseline Python server. Current result: **19/19 passed, 0 failed**.

- Legacy `lharries/whatsapp-mcp` schema migration preserves all rows and adds new columns, `receipts`/`calls` tables, and indexes.
- MCP `tools/list` matches exactly: 22 default tools, 24 with `WA_ALLOW_OWN_MESSAGE_CHANGES=1`.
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
make test    # runs blood test (20/20 tests)
make check   # type/effect check
```

### CLI Modes

```bash
# Unified single binary: MCP stdio + embedded whatsmeow engine (recommended)
WHATSAPP_DB_PATH=/path/to/store/messages.db \
WHATSMEOW_DB_PATH=/path/to/store/whatsapp.db \
./whatsapp-mcp-blood serve

# Standalone HTTP REST bridge (+ embedded whatsmeow engine)
./whatsapp-mcp-blood bridge

# Standalone MCP stdio server (read-only SQLite + HTTP calls to bridge)
./whatsapp-mcp-blood mcp

# Add --offline (or WA_OFFLINE_MOCK=1) to any mode for local testing without WhatsApp
./whatsapp-mcp-blood serve --offline
./whatsapp-mcp-blood bridge --offline
./whatsapp-mcp-blood mcp --offline
```

### MCP Client Config (Claude Desktop / Cursor)

Unified single-binary mode:

```json
{
  "mcpServers": {
    "whatsapp": {
      "command": "/absolute/path/to/whatsapp-mcp-blood",
      "args": ["serve"],
      "env": {
        "WHATSAPP_DB_PATH": "/absolute/path/to/store/messages.db",
        "WHATSMEOW_DB_PATH": "/absolute/path/to/store/whatsapp.db"
      }
    }
  }
}
```

To run separate bridge and MCP processes instead, start `whatsapp-mcp-blood bridge` as a background service and change `"args": ["serve"]` to `"args": ["mcp"]` (with `WHATSAPP_API_URL` if not using `http://localhost:8080/api`).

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
| `WEBHOOK_URL` | `http://localhost:8769/whatsapp/webhook` | Outbound webhook POST URL (`X-Bridge-Token` header sent only when explicitly set) |
| `WEBHOOK_ENABLED` | `true` | Set to `false` to disable outbound webhooks |
| `WHATSAPP_AUTO_DOWNLOAD_MEDIA` | `true` | Automatically download incoming media |
| `FORWARD_SELF` | `true` | Forward self-sent messages to webhooks |
| `WA_ALLOW_OWN_MESSAGE_CHANGES` | `false` | Set to `1` to expose `edit_message` and `delete_message` (24 tools vs 22 default) |
| `WA_OFFLINE_MOCK` | `false` | Same as `--offline`: use mock connected engine instead of `whatsmeow` |
| `WHATSAPP_MCP_TRANSPORT` | `stdio` | Parsed for compatibility; current binary serves `stdio` |
| `WHATSAPP_MCP_HOST` | `127.0.0.1` | Parsed for compatibility |
| `WHATSAPP_MCP_PORT` | `8000` | Parsed for compatibility |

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
