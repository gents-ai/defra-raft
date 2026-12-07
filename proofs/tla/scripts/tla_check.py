#!/usr/bin/env python3
"""Model-check TLA+ configurations and compare TLC's result with each header.

Usage:
  tla_check.py check-headers
  tla_check.py run (--all | --spec S | --config C)
"""

import argparse
import hashlib
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

TLA = Path(__file__).resolve().parents[1]
GENERATED = TLA / "generated"
TLA_TOOLS = {
    "version": "1.7.4",
    "url": "https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar",
    "sha256": "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88",
}
JVM_OPTIONS = ["-Xss16m", "-XX:+UseParallelGC"]

IDENT = r"[A-Za-z_][A-Za-z0-9_]*"
LEAN_NAME = r"[A-Za-z_][A-Za-z0-9_'?!]*(?:\.[A-Za-z_][A-Za-z0-9_'?!]*)+"
CRATE = r"[a-z][a-z0-9_-]*"
EXPECT = re.compile(rf"\\\* expect: (holds|deadlock|violates ({IDENT})( initially)?)")
STATES = re.compile(r"\\\* states: ([1-9][0-9]*)")
MODULE = re.compile(rf"-{{4,}} MODULE ({IDENT}) -{{4,}}")
LEAN = re.compile(rf"\\\* lean: (none|{LEAN_NAME}(?:, {LEAN_NAME})*)")
CRATES = re.compile(rf"\\\* crates: (none|{CRATE}(?:, {CRATE})*)")
MODULE_PREFIX = "LeanDecision_"
CFG_KEYWORDS = {
    "CONSTANT": "CONSTANTS", "CONSTANTS": "CONSTANTS", "INIT": "INIT", "NEXT": "NEXT",
    "SPECIFICATION": "SPECIFICATION", "INVARIANT": "INVARIANT", "INVARIANTS": "INVARIANT",
    "PROPERTY": "PROPERTY", "PROPERTIES": "PROPERTY", "CHECK_DEADLOCK": "CHECK_DEADLOCK",
    "SYMMETRY": "SYMMETRY", "VIEW": "VIEW", "CONSTRAINT": "CONSTRAINT", "CONSTRAINTS": "CONSTRAINT",
    "ACTION_CONSTRAINT": "ACTION_CONSTRAINT", "ACTION_CONSTRAINTS": "ACTION_CONSTRAINT",
    "POSTCONDITION": "POSTCONDITION", "ALIAS": "ALIAS",
}
Expect = namedtuple("Expect", "verdict floor")


class HeaderError(Exception):
    pass


def strip_comments(text: str) -> str:
    return re.sub(r"\\\*[^\n]*", "", re.sub(r"\(\*.*?\*\)", " ", text, flags=re.S))


def cfg_sections(text: str) -> dict[str, list[str]]:
    sections, current = {}, None
    for tok in re.findall(r'"(?:\\.|[^"\\])*"|[^\s"]+', strip_comments(text)):
        if tok in CFG_KEYWORDS:
            current = CFG_KEYWORDS[tok]
            sections.setdefault(current, [])
        elif current is not None:
            sections[current].append(tok)
    return sections


def expectation(cfg: Path) -> Expect:
    raw = cfg.read_text()
    lines = raw.splitlines()
    match = EXPECT.fullmatch(lines[0]) if lines else None
    if not match:
        raise HeaderError(f"{cfg.name}: first line must be `\\* expect: holds|deadlock|violates <Name>[ initially]`")
    floor = 2
    if len(lines) > 1 and lines[1].startswith("\\* states:"):
        states = STATES.fullmatch(lines[1])
        if not states:
            raise HeaderError(f"{cfg.name}: second line must be `\\* states: <N>`")
        floor = int(states.group(1))
    sections = cfg_sections(raw)
    if match.group(2) and match.group(2) not in (sections.get("INVARIANT", []) + sections.get("PROPERTY", [])):
        raise HeaderError(f"{cfg.name}: expects {match.group(2)} violated but does not check it")
    if match.group(1) == "deadlock" and sections.get("CHECK_DEADLOCK") == ["FALSE"]:
        raise HeaderError(f"{cfg.name}: expects deadlock but sets CHECK_DEADLOCK FALSE")
    return Expect(match.group(1), floor)


def extends(module_file: Path) -> list[str]:
    text = strip_comments(module_file.read_text())
    names = [n for m in re.finditer(rf"\bEXTENDS\s+({IDENT}(?:\s*,\s*{IDENT})*)", text) for n in re.findall(IDENT, m.group(1))]
    return names + re.findall(rf"\bINSTANCE\s+({IDENT})", text)


def specs() -> dict[str, Path]:
    return {p.stem: p for p in sorted(TLA.glob("*.tla")) if not p.stem.startswith("MC")}


def configs() -> list[Path]:
    return sorted(TLA.glob("*.cfg"))


def spec_of(cfg: Path, known: dict[str, Path]) -> str:
    if cfg.stem in known:
        return cfg.stem
    module = cfg.with_suffix(".tla")
    if not module.exists():
        raise HeaderError(f"{cfg.name}: no module {module.name}")
    named = [name for name in extends(module) if name in known]
    if len(named) != 1:
        raise HeaderError(f"{module.name}: must extend exactly one spec, extends {named}")
    return named[0]


def spec_lean_owners(spec: Path) -> list[str]:
    lines = spec.read_text().splitlines()
    if len(lines) < 3 or not MODULE.fullmatch(lines[0]):
        raise HeaderError(f"{spec.name}: must start with MODULE line, then lean and crates lines")
    lean = LEAN.fullmatch(lines[1])
    if not lean:
        raise HeaderError(f"{spec.name}: line 2 must be `\\* lean: none` or `\\* lean: <Owner>, ...`")
    if not CRATES.fullmatch(lines[2]):
        raise HeaderError(f"{spec.name}: line 3 must be `\\* crates: none` or `\\* crates: <crate>, ...`")
    return [] if lean.group(1) == "none" else lean.group(1).split(", ")


def generated_module(owner: str) -> str:
    return MODULE_PREFIX + "_".join(owner.removeprefix("Conformance.").split(".")[:-1])


def find_java() -> str:
    home = Path.home()
    candidates = [
        os.environ.get("JAVA"),
        str(Path(jh) / "bin/java") if (jh := os.environ.get("JAVA_HOME")) else None,
        *[str(p) for p in sorted((home / ".cache/gents-tla").glob("jdk-*/Contents/Home/bin/java"))],
        *[str(p) for p in sorted((home / ".cache/gents-tla").glob("jdk-*/bin/java"))],
        "/opt/homebrew/opt/openjdk@17/bin/java",
        "/opt/homebrew/opt/openjdk/bin/java",
        "/opt/homebrew/opt/java/bin/java",
        "/usr/local/opt/openjdk@17/bin/java",
        "/usr/local/opt/java/bin/java",
    ]
    w = shutil.which("java")
    if w and not (platform.system() == "Darwin" and w == "/usr/bin/java"):
        candidates.append(w)
    for cand in candidates:
        if cand and Path(cand).is_file() and os.access(cand, os.X_OK):
            return cand
    raise RuntimeError("No working Java runtime found (set JAVA or JAVA_HOME)")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def ensure_tla2tools() -> Path:
    ver, digest = TLA_TOOLS["version"], TLA_TOOLS["sha256"]
    for sub in ("defra-raft-tla", "gents-tla"):
        p = Path.home() / f".cache/{sub}/tla2tools-{ver}.jar"
        if p.is_file() and sha256_file(p) == digest:
            return p
    dest = Path.home() / f".cache/defra-raft-tla/tla2tools-{ver}.jar"
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".tmp")
    urllib.request.urlretrieve(TLA_TOOLS["url"], tmp)
    if sha256_file(tmp) != digest:
        tmp.unlink(missing_ok=True)
        raise RuntimeError("tla2tools SHA-256 mismatch")
    tmp.replace(dest)
    return dest


def parse_tlc_output(output: str) -> tuple[str, int]:
    distinct = int(([0] + [int(m.group(1)) for m in re.finditer(r"(\d+)\s+distinct states found", output)])[-1])
    for pattern, fmt in (
        (r"Error:\s+Invariant\s+(\w+)\s+is violated by the initial state", "violates {} initially"),
        (r"Error:\s+Invariant\s+(\w+)\s+is violated", "violates {}"),
        (r"Error:\s+Action property\s+(\w+)\s+is violated", "violates {}"),
    ):
        if m := re.search(pattern, output):
            return fmt.format(m.group(1)), distinct
    if re.search(r"Error:\s+Temporal properties were violated", output):
        return "violates Temporal", distinct
    if "Error: Deadlock reached." in output:
        return "deadlock", distinct
    if "Model checking completed. No error has been found." in output:
        return "holds", distinct
    return "error", distinct


def run_one(cfg: Path, java: str, jar: Path) -> tuple[str, bool, str, float]:
    t0 = time.monotonic()
    exp = expectation(cfg)
    with tempfile.TemporaryDirectory(prefix="tlc-") as tmp:
        cmd = [
            java, *JVM_OPTIONS, f"-Djava.io.tmpdir={tmp}", f"-DTLA-Library={GENERATED}",
            "-cp", str(jar), "tlc2.TLC", "-workers", "4", "-fp", "0",
            "-metadir", tmp, "-config", str(cfg), str(cfg.with_suffix(".tla")),
        ]
        proc = subprocess.run(cmd, cwd=TLA, capture_output=True, text=True)
        out = proc.stdout + "\n" + proc.stderr
    verdict, states = parse_tlc_output(out)
    elapsed = time.monotonic() - t0
    rc_ok = (proc.returncode == 0) if exp.verdict == "holds" else (proc.returncode in (0, 12))
    ok = rc_ok and verdict == exp.verdict and states >= exp.floor
    detail = f"got={verdict} expected={exp.verdict} states={states} (floor={exp.floor}) rc={proc.returncode}"
    if not ok:
        detail = f"{detail}\n--- TLC tail ---\n" + "\n".join(out.splitlines()[-35:])
    return cfg.name, ok, detail, elapsed


def cmd_check_headers() -> int:
    known, errors = specs(), []
    for path in known.values():
        try:
            imps = extends(path)
            for owner in spec_lean_owners(path):
                gm = generated_module(owner)
                if gm not in imps:
                    errors.append(f"{path.name}: names `{owner}` but does not EXTENDS `{gm}`")
                if not (GENERATED / f"{gm}.tla").exists():
                    errors.append(f"{path.name}: missing generated module `{gm}.tla`")
        except HeaderError as e:
            errors.append(str(e))
    for cfg in configs():
        try:
            spec_of(cfg, known)
            expectation(cfg)
        except HeaderError as e:
            errors.append(str(e))
    if errors:
        for e in errors:
            print(f"ERROR: {e}", file=sys.stderr)
        return 1
    print(f"Headers OK ({len(known)} specs, {len(configs())} configs)")
    return 0


def cmd_run(args) -> int:
    known = specs()
    if args.all:
        selected = configs()
    elif args.config:
        selected = []
        for name in args.config:
            p = TLA / (name if name.endswith(".cfg") else f"{name}.cfg")
            if not p.exists():
                print(f"ERROR: config not found: {p}", file=sys.stderr)
                return 1
            selected.append(p)
    else:
        selected = [cfg for cfg in configs() if spec_of(cfg, known) in args.spec]
    if not selected:
        print("No TLA+ configs selected.", file=sys.stderr)
        return 1
    java, jar, failures = find_java(), ensure_tla2tools(), 0
    with ThreadPoolExecutor(max_workers=min(len(selected), os.cpu_count() or 4)) as pool:
        for fut in as_completed([pool.submit(run_one, cfg, java, jar) for cfg in selected]):
            name, ok, detail, elapsed = fut.result()
            print(f"[{'PASS' if ok else 'FAIL'}] {name:42s} ({elapsed:5.2f}s) {detail.splitlines()[0]}")
            if not ok:
                failures += 1
                print(detail, file=sys.stderr)
    return 1 if failures else 0


def main() -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check-headers")
    run_p = sub.add_parser("run")
    run_p.add_argument("--all", action="store_true")
    run_p.add_argument("--spec", action="append", default=[])
    run_p.add_argument("--config", action="append", default=[])
    args = parser.parse_args()
    return cmd_check_headers() if args.cmd == "check-headers" else cmd_run(args)


if __name__ == "__main__":
    sys.exit(main())
