BLOOD ?= blood
BINARY := whatsapp-mcp-blood
ENGINE_DIR := native/wa_engine
ENGINE_LIB := $(ENGINE_DIR)/libwa_engine.a

.PHONY: all engine build test process-test mcp-compare old-suite check lint bench upstream-check clean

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
	WA_SEND_DISABLED=1 python3 tests/multiprocess_test.py
	python3 -B tests/mcp_guards_test.py
	python3 -B tests/mcp_parity_test.py
	python3 -B tests/repair_chat_names_test.py
	python3 -B tests/convert_message_times_test.py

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
