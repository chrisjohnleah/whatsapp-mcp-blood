BLOOD ?= blood
BINARY := whatsapp-mcp-blood
ENGINE_DIR := native/wa_engine
ENGINE_LIB := $(ENGINE_DIR)/libwa_engine.a

.PHONY: all engine build test check lint bench clean

all: engine build

engine:
	cd $(ENGINE_DIR) && bash build.sh

$(ENGINE_LIB):
	cd $(ENGINE_DIR) && bash build.sh

build: $(ENGINE_LIB)
	$(BLOOD) build whatsapp_mcp_blood.main -o $(BINARY)

test:
	$(BLOOD) test

check:
	$(BLOOD) check

lint:
	$(BLOOD) lint

bench: build
	python3 bench/run_bench.py

clean:
	rm -f $(BINARY) $(ENGINE_LIB) $(ENGINE_DIR)/libwa_engine.h
