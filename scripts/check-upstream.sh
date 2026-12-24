#!/usr/bin/env bash
set -euo pipefail

# Checks upstream repos recorded in UPSTREAM_SYNC.json for new commits since last sync.
# Usage: bash scripts/check-upstream.sh [--markdown] [--fail-on-updates]

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
SYNC_FILE="${ROOT_DIR}/UPSTREAM_SYNC.json"

MARKDOWN=0
FAIL_ON_UPDATES=0
for arg in "$@"; do
  case "$arg" in
    --markdown) MARKDOWN=1 ;;
    --fail-on-updates) FAIL_ON_UPDATES=1 ;;
  esac
done

python3 - "$SYNC_FILE" "$MARKDOWN" "$FAIL_ON_UPDATES" <<'PY'
import json
import os
import sys
import urllib.error
import urllib.request

sync_file, markdown_flag, fail_flag = sys.argv[1], sys.argv[2] == "1", sys.argv[3] == "1"
with open(sync_file, "r", encoding="utf-8") as f:
    data = json.load(f)

token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or ""
headers = {"Accept": "application/vnd.github+json", "User-Agent": "whatsapp-mcp-blood-upstream-watch"}
if token:
    headers["Authorization"] = f"Bearer {token}"

def gh_get(url):
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))

has_updates = False
lines = []
if markdown_flag:
    lines.append("## Upstream Sync Check\n")
    lines.append(f"Baseline date: `{data.get('synced_at', 'unknown')}`\n")

for item in data.get("upstreams", []):
    repo = item["repo"]
    branch = item.get("branch", "main")
    base_sha = item["last_synced_sha"]
    try:
        comp = gh_get(f"https://api.github.com/repos/{repo}/compare/{base_sha}...{branch}")
        ahead = comp.get("ahead_by", 0)
        commits = comp.get("commits", [])
        head_sha = comp.get("base_commit", {}).get("sha", "")
        if commits:
            head_sha = commits[-1]["sha"]
        if ahead > 0:
            has_updates = True
            lines.append(f"### `{repo}` — **{ahead} new commit(s)** on `{branch}` (latest `{head_sha[:12]}`)")
            for c in commits[-15:]:
                sha = c["sha"][:8]
                msg = (c["commit"]["message"] or "").splitlines()[0]
                url = c.get("html_url", "")
                lines.append(f"- [`{sha}`]({url}) {msg}")
            if ahead > 15:
                lines.append(f"- *(showing latest 15 of {ahead} commits)*")
            lines.append("")
        else:
            lines.append(f"### `{repo}` — up to date (`{base_sha[:12]}`)\n")
    except urllib.error.HTTPError as e:
        lines.append(f"### `{repo}` — check failed (HTTP {e.code})\n")
    except Exception as e:
        lines.append(f"### `{repo}` — check failed ({e})\n")

print("\n".join(lines))
if fail_flag and has_updates:
    sys.exit(2)
PY
