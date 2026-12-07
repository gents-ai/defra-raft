.PHONY: lean-build lean-check-sorry lean-regen tla-check test pack-build verify

lean-build:
	cd proofs/lean && lake build

lean-check-sorry:
	@! rg -n '(^|\s)(sorry|admit|axiom|unsafe)\b' proofs/lean/DefraRaft --glob '*.lean' | grep -v -- '--'

lean-regen: lean-build
	cargo run -p defra-raft-conformance --example regen

tla-check:
	python3 proofs/tla/scripts/tla_check.py check-headers
	python3 proofs/tla/scripts/tla_check.py run --all

test:
	RUST_MIN_STACK=16777216 cargo test --workspace

pack-build:
	gents config pack build pack --out /tmp/gents.defra_raft-0.1.0.pack
	gents config pack check pack
	gents config pack test pack

eval-gents:
	python3 scripts/eval/run_gents_live_eval.py

eval-ui:
	python3 scripts/eval/visualizer.py --port 8787 --sandbox

verify: lean-check-sorry lean-build tla-check test
