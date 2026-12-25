MAELSTROM_VERSION ?= 0.2.3
MAELSTROM_DIR     ?= .maelstrom
BIN               ?= bin
MAELSTROM         ?= $(MAELSTROM_DIR)/maelstrom

.PHONY: all build test workloads maelstrom clean

all: build

build:
	@mkdir -p $(BIN)
	go build -o $(BIN)/ ./cmd/...

maelstrom:
	@mkdir -p $(MAELSTROM_DIR)
	@test -x $(MAELSTROM) || (cd $(MAELSTROM_DIR) && \
	  curl -sSL -o maelstrom.tar.bz2 \
	    https://github.com/jepsen-io/maelstrom/releases/download/v$(MAELSTROM_VERSION)/maelstrom.tar.bz2 && \
	  tar xjf maelstrom.tar.bz2 --strip-components=1)

test:
	go test ./...

workloads: build maelstrom
	MAELSTROM=$(abspath $(MAELSTROM)) BIN=$(abspath $(BIN)) ./scripts/run-workloads.sh

clean:
	rm -rf $(BIN) results
