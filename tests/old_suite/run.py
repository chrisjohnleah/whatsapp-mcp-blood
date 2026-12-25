#!/usr/bin/env python3
"""Runs the Python server's tests against this server.

    BRIDGE_BIN=.blood/bridge-test python3 tests/old_suite/run.py [pytest args]

OLD_SERVER_DIR is a checkout of the Python server with its .venv. SHIM_SEND_HOOK,
if set, is the send hook the launcher would set. The failures that are expected
are listed, with reasons, in conftest.py. Nothing outside a temporary folder is
written, and no bridge is real.
"""

import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
BIN = os.path.abspath(os.environ.get("BRIDGE_BIN", os.path.join(REPO, ".blood", "bridge-test")))
OLD = os.path.expanduser(os.environ.get("OLD_SERVER_DIR", "~/Repositories/whatsapp-mcp/whatsapp-mcp-server"))


def main():
    if not os.path.isfile(os.path.join(OLD, "main.py")):
        print(f"skipped: no Python server at {OLD}")
        return 0
    with tempfile.TemporaryDirectory(prefix="wa-old-suite-") as tmp:
        shim = os.path.join(tmp, "server")
        shutil.copytree(OLD, shim, ignore=shutil.ignore_patterns(".venv", "__pycache__", ".pytest_cache"))
        shutil.copy(os.path.join(HERE, "conftest.py"), os.path.join(shim, "tests", "conftest.py"))
        env = {k: v for k, v in os.environ.items()
               if k not in ("HW_STAFF_SIGNOFF", "WA_SEND_DISABLED", "WA_STAFF_SIGNOFF")}
        env.update(NEW_BIN=BIN, RPCLOG=os.path.join(tmp, "rpc.log"), PYTHONDONTWRITEBYTECODE="1",
                   FAKE_DB=os.path.join(tmp, "empty", "messages.db"), WHATSAPP_API_URL="http://127.0.0.1:1/api",
                   WHATSAPP_DB_PATH=os.path.join(tmp, "none.db"), WHATSMEOW_DB_PATH=os.path.join(tmp, "none-wa.db"),
                   HW_STAFF_SIGNOFF_FILE=os.devnull, HW_CUSTOMERS_FILE=os.devnull, WA_ALLOW_OWN_MESSAGE_CHANGES="1",
                   WHATSAPP_BRIDGE_TOKEN="fake-token-0123456789")
        os.makedirs(os.path.join(tmp, "empty"))
        subprocess.run([BIN, "serve", "--offline"], cwd=tmp, input="", capture_output=True, text=True, timeout=120,
                       check=True, env=dict(env, WHATSAPP_DB_PATH=env["FAKE_DB"], WA_SEND_DISABLED="1",
                                            WHATSMEOW_DB_PATH=os.path.join(tmp, "empty", "whatsapp.db")))
        done = subprocess.run([os.path.join(OLD, ".venv", "bin", "python"), "-B", "-m", "pytest",
                               "-p", "no:cacheprovider", "-q", "--tb=short", "-rfE", *sys.argv[1:], "tests"],
                              cwd=shim, env=env)
        reached = set()
        if os.path.exists(env["RPCLOG"]):
            with open(env["RPCLOG"]) as log:
                reached = {line.split("\t")[0] for line in log}
        print(f"tests that reached this server: {len(reached)} (the rest test Python code alone)")
        # A run that never reached the binary tested Python alone and proves nothing.
        return done.returncode or (0 if reached else 1)


if __name__ == "__main__":
    sys.exit(main())
