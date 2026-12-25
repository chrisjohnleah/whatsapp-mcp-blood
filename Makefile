BLOOD ?= blood
BINARY := whatsapp-mcp-blood
ENGINE_DIR := native/wa_engine
ENGINE_LIB := $(ENGINE_DIR)/libwa_engine.a

# The suites `release-check` runs, longest first so that they pack well.
SUITES := compare multiprocess old blood parity guards go scripts
suite_compare := python3 -B tests/mcp_old_vs_new.py --slow
suite_multiprocess := WA_SEND_DISABLED=1 python3 -B tests/multiprocess_test.py
suite_old := python3 -B tests/old_suite/run.py
suite_blood = $(BLOOD) test
suite_parity := python3 -B tests/mcp_parity_test.py
suite_guards := python3 -B tests/mcp_guards_test.py
suite_go := cd $(ENGINE_DIR) && WA_SEND_DISABLED=1 go test -count=1 ./...
suite_scripts := python3 -B tests/repair_chat_names_test.py && python3 -B tests/convert_message_times_test.py
JOBS ?= 2
OLD_SERVER_DIR ?= $(HOME)/Repositories/whatsapp-mcp/whatsapp-mcp-server
export OLD_SERVER_DIR

.PHONY: all engine build test process-test mcp-compare old-suite release-check check lint bench upstream-check clean

all: engine build

engine:
	cd $(ENGINE_DIR) && bash build.sh

# Without these prerequisites `make build` relinks an old archive and leaves engine changes out.
$(ENGINE_LIB): $(wildcard $(ENGINE_DIR)/*.go) $(ENGINE_DIR)/go.mod $(ENGINE_DIR)/go.sum $(ENGINE_DIR)/build.sh
	cd $(ENGINE_DIR) && bash build.sh

build: $(ENGINE_LIB)
	$(BLOOD) build whatsapp_mcp_blood.main -o $(BINARY)

test:
	$(BLOOD) test

# Real processes against `bridge --offline`, built aside so a running bridge's binary is left alone.
process-test: $(ENGINE_LIB)
	$(BLOOD) build whatsapp_mcp_blood.main -o .blood/bridge-test
	$(suite_multiprocess)
	$(suite_guards)
	$(suite_parity)
	$(suite_scripts)

# Everything that must pass before a release: one build, then every suite, JOBS at a time,
# each to its own log in .blood/release/. Needs the Python server's checkout with its .venv
# (OLD_SERVER_DIR), ffmpeg and Go. Takes about 6 minutes with JOBS=2, most of it the slow
# calls in the old-against-new comparison.
release-check: $(ENGINE_LIB)
	@test -x "$(OLD_SERVER_DIR)/.venv/bin/python" || { echo "release-check needs the Python server and its .venv (OLD_SERVER_DIR)"; exit 1; }
	@command -v ffmpeg >/dev/null || { echo "release-check needs ffmpeg"; exit 1; }
	$(BLOOD) build whatsapp_mcp_blood.main -o .blood/bridge-test
	@rm -rf .blood/release && mkdir -p .blood/release
	@start=$$(date +%s); $(MAKE) --no-print-directory -k -j$(JOBS) $(SUITES:%=suite-%); status=$$?; \
	echo "release-check: $$(($$(date +%s) - start))s, exit $$status"; exit $$status

suite-%:
	@start=$$(date +%s); \
	if ( $(suite_$*) ) > .blood/release/$*.log 2>&1; then echo "ok      $* ($$(($$(date +%s) - start))s)"; \
	else echo "FAILED  $* ($$(($$(date +%s) - start))s), end of .blood/release/$*.log:"; tail -n 30 .blood/release/$*.log; exit 1; fi

check:
	$(BLOOD) check

lint:
	$(BLOOD) lint

bench: build
	python3 bench/run_bench.py

upstream-check:
	bash scripts/check-upstream.sh --markdown

clean:
	rm -f $(BINARY) $(ENGINE_LIB) $(ENGINE_DIR)/libwa_engine.h

# Needs a checkout of the Python server; see the script.
mcp-compare: .blood/bridge-test
	python3 -B tests/mcp_old_vs_new.py

# The Python server's own tests, run against this one.
old-suite: .blood/bridge-test
	python3 -B tests/old_suite/run.py
