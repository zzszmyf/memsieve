.PHONY: build test bench fmt lint clean go-build go-test ffi-build ffi-test header header-check loadgen ci

build:
	cargo build --workspace

test:
	cargo test --workspace

# Run Go tests (builds/stages the Rust FFI library first).
go-test: ffi-build
	cd go && go test -race ./...

fmt:
	cargo fmt --all -- --check
	@cd go && out="$$(gofmt -l .)"; \
	if [ -n "$$out" ]; then echo "gofmt needed on: $$out" >&2; exit 1; fi

lint:
	cargo clippy --workspace --all-targets -- -D warnings
	cd go && go vet ./...

go-build: ffi-build
	cd go && go build ./...

# Build memsieve-ffi (release) and stage dist/include + dist/lib.
# Cross-compile with e.g. `make ffi-build TARGET=x86_64-unknown-linux-gnu`.
ffi-build:
	./scripts/build-ffi.sh $(TARGET)

# Compile and run the C smoke test against the static and shared libraries.
ffi-test: ffi-build
	./scripts/test-ffi-c.sh

# Regenerate crates/memsieve-ffi/include/memsieve.h from Rust (requires cbindgen).
header:
	./scripts/gen-header.sh

# Fail if the committed header is stale (requires cbindgen).
header-check:
	./scripts/gen-header.sh --check

bench:
	cargo bench --workspace

# Benchmark load generator (implemented in issue #20).
loadgen:
	@if [ -x scripts/loadgen.sh ]; then \
		./scripts/loadgen.sh $(LOADGEN_ARGS); \
	else \
		echo "error: scripts/loadgen.sh not found (see issue #20)" >&2; exit 1; \
	fi

clean:
	cargo clean
	rm -rf dist
	rm -f go/bin/*

# Local equivalent of CI (.github/workflows/ci.yml); requires cbindgen.
ci: fmt lint header-check test ffi-build ffi-test go-test
