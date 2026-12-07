.PHONY: lean-build lean-check-sorry lean-regen tla-check test verify

lean-build:
	cd proofs/lean && lake build

lean-check-sorry:
	@! rg -n '^\s*sorry\b|(\bby\b|:=)\s*sorry\b' proofs/lean/DefraRaft

lean-regen: lean-build
	cargo run -p defra-raft-conformance --example regen

tla-check:
	python3 proofs/tla/scripts/tla_check.py check-headers
	python3 proofs/tla/scripts/tla_check.py run --all

test:
	cargo test --workspace

verify: lean-check-sorry lean-build tla-check test
