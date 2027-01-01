.PHONY: build test bench fmt lint clean go-build

build:
	cargo build --workspace

test:
	cargo test --workspace
	cd go && go test ./...

fmt:
	cargo fmt --all -- --check
	cd go && gofmt -l .

lint:
	cargo clippy --workspace --all-targets -- -D warnings
	cd go && go vet ./...

go-build:
	cd go && go build ./...

bench:
	cargo bench --workspace

clean:
	cargo clean
	rm -f go/bin/*
