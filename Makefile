.PHONY: lean-build lean-check-sorry lean-regen tla-check test actor-build pack-build maelstrom verify

GENTS_REPO ?= $(CURDIR)/proofs/.lake/packages/proofs
TLA_CHECK := $(GENTS_REPO)/crates/gents/proofs/tla/scripts/tla_check.py
GENTS ?= gents

lean-build:
	cd proofs && lake build contracts

lean-check-sorry:
	@! rg -n '(^|\s)(sorry|admit|axiom|unsafe)\b' proofs/DefraRaft --glob '*.lean' | grep -v -- '--'

lean-regen: lean-build
	cargo run -p defra-raft-conformance --example regen

tla-check: lean-build
	python3 "$(TLA_CHECK)" check-headers \
		--tla-dir proofs/tla \
		--repo-root . \
		--library-dir "$(GENTS_REPO)/crates/gents/proofs/tla/generated" \
		--schema "$(GENTS_REPO)/crates/gents-lean-vocab/families.schema.json" \
		--schema proofs/families.schema.json \
		--proofs-dir proofs/DefraRaft \
		--proofs-dir "$(GENTS_REPO)/crates/gents/proofs/Proofs"
	python3 "$(TLA_CHECK)" run --all \
		--tla-dir proofs/tla \
		--repo-root . \
		--library-dir "$(GENTS_REPO)/crates/gents/proofs/tla/generated"

actor-build:
	cargo build --manifest-path crates/raft-actor/Cargo.toml --target wasm32-wasip1 --release
	@STAGE=$$(mktemp -d) && \
		cp crates/raft-actor/afb.toml crates/raft-actor/manifold.json "$$STAGE/" && \
		mkdir -p "$$STAGE/source" "$$STAGE/precompiled/wasm32-wasip1" && \
		cp crates/raft-actor/source/*.rs "$$STAGE/source/" && \
		cp crates/raft-actor/target/wasm32-wasip1/release/raft_actor.wasm "$$STAGE/precompiled/wasm32-wasip1/main.wasm" && \
		(cd "$$STAGE" && COPYFILE_DISABLE=1 tar -cf - afb.toml manifold.json precompiled/wasm32-wasip1/main.wasm source/main.rs source/host.rs source/store.rs source/groups.rs) | zstd -q -f -o pack/plugins/raft_actor.afb && \
		rm -rf "$$STAGE"

test:
	RUST_MIN_STACK=16777216 cargo test --workspace
	cargo test --manifest-path crates/raft-actor/Cargo.toml

pack-build: actor-build
	mkdir -p dist
	$(GENTS) config pack build pack --out dist/gents.raft.pack
	$(GENTS) config pack verify dist/gents.raft.pack
	$(GENTS) config pack check pack
	$(GENTS) config pack test pack

MAELSTROM ?= $(HOME)/.cache/maelstrom/maelstrom/maelstrom

maelstrom:
	cargo build --release -p defra-raft-core --example maelstrom_lin_kv --example maelstrom_txn_rw
	@"$(MAELSTROM)" test -w lin-kv --bin "$$PWD/target/release/examples/maelstrom_lin_kv" --node-count 3 --concurrency 2n --rate 25 --time-limit 25 --nemesis partition --nemesis-interval 5 --consistency-models linearizable
	@"$(MAELSTROM)" test -w lin-kv --bin "$$PWD/target/release/examples/maelstrom_lin_kv" --node-count 5 --concurrency 2n --rate 20 --time-limit 25 --latency 50 --latency-dist exponential --nemesis partition --nemesis-interval 3 --consistency-models linearizable
	@"$(MAELSTROM)" test -w txn-rw-register --bin "$$PWD/target/release/examples/maelstrom_txn_rw" --node-count 5 --concurrency 4n --rate 40 --time-limit 25 --max-txn-length 4 --consistency-models strict-serializable --latency 50 --latency-dist exponential --nemesis partition --nemesis-interval 3

verify: lean-check-sorry lean-build tla-check test actor-build
