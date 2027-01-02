#!/usr/bin/env python3
"""Hard repository gate forbidding all `unsafe` Rust code and manifest/config opt-outs.

Verifies three invariants across the entire repository (excluding `target/`, `.git/`,
`node_modules/`, and archived audit snapshots under `docs/audits/`):
1. Root `Cargo.toml` sets `[workspace.lints.rust] unsafe_code = "forbid"`, and every package
   `Cargo.toml` either inherits `[lints] workspace = true` (workspace members) or explicitly sets
   `[lints.rust] unsafe_code = "forbid"` (standalone packages).
2. No `.cargo/config.toml` / `.cargo/config` weakens lints via `--cap-lints` or `-A`/`-W`/`-D`
   on `unsafe_code`.
3. No `.rs` source file contains the `unsafe` keyword or any non-`forbid` `unsafe_code` lint
   directive outside comments and string/char literals.
"""

from __future__ import annotations

import pathlib
import sys
import tomllib

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
SKIP_DIR_NAMES = {"target", ".git", "node_modules"}
SKIP_PREFIXES = (("docs", "audits"),)


def should_skip(rel: pathlib.Path) -> bool:
    parts = rel.parts
    if any(part in SKIP_DIR_NAMES for part in parts):
        return True
    for prefix in SKIP_PREFIXES:
        if len(parts) >= len(prefix) and parts[: len(prefix)] == prefix:
            return True
    return False


def is_ident_start(ch: str) -> bool:
    return ch == "_" or ch.isalpha()


def is_ident_continue(ch: str) -> bool:
    return ch == "_" or ch.isalnum()


def scan_rust_tokens(src: str) -> list[tuple[int, str, str]]:
    """Yields `(line_no, kind, text)` for Rust identifiers and delimiters outside comments/literals."""
    tokens: list[tuple[int, str, str]] = []
    n = len(src)
    i = 0
    line = 1

    while i < n:
        ch = src[i]

        if ch == "\n":
            line += 1
            i += 1
            continue

        # Line comment: // ...
        if ch == "/" and i + 1 < n and src[i + 1] == "/":
            i += 2
            while i < n and src[i] != "\n":
                i += 1
            continue

        # Nested block comment: /* ... */
        if ch == "/" and i + 1 < n and src[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if src[i] == "\n":
                    line += 1
                    i += 1
                elif src[i] == "/" and i + 1 < n and src[i + 1] == "*":
                    depth += 1
                    i += 2
                elif src[i] == "*" and i + 1 < n and src[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue

        # Raw string literals: r"...", r#"..."#, br#"..."#, cr#"..."#
        raw_prefix = 0
        if ch == "r":
            raw_prefix = 1
        elif ch in ("b", "c") and i + 1 < n and src[i + 1] == "r":
            raw_prefix = 2
        if raw_prefix:
            j = i + raw_prefix
            hashes = 0
            while j < n and src[j] == "#":
                hashes += 1
                j += 1
            if j < n and src[j] == '"':
                j += 1
                closing = '"' + ("#" * hashes)
                while j < n:
                    if src.startswith(closing, j):
                        j += len(closing)
                        break
                    if src[j] == "\n":
                        line += 1
                    j += 1
                i = j
                continue

        # Byte / C string literal: b"..." or c"..."
        if ch in ("b", "c") and i + 1 < n and src[i + 1] == '"':
            i += 2
            while i < n:
                if src[i] == "\\" and i + 1 < n:
                    if src[i + 1] == "\n":
                        line += 1
                    i += 2
                elif src[i] == '"':
                    i += 1
                    break
                else:
                    if src[i] == "\n":
                        line += 1
                    i += 1
            continue

        # Normal string literal: "..."
        if ch == '"':
            i += 1
            while i < n:
                if src[i] == "\\" and i + 1 < n:
                    if src[i + 1] == "\n":
                        line += 1
                    i += 2
                elif src[i] == '"':
                    i += 1
                    break
                else:
                    if src[i] == "\n":
                        line += 1
                    i += 1
            continue

        # Byte char literal: b'x' or b'\''
        if ch == "b" and i + 1 < n and src[i + 1] == "'":
            i += 2
            while i < n:
                if src[i] == "\\" and i + 1 < n:
                    i += 2
                elif src[i] == "'":
                    i += 1
                    break
                else:
                    i += 1
            continue

        # Char literal vs lifetime: `'x'`, `'\''`, `'\u{1F600}'` vs `'a` / `'static`
        if ch == "'":
            if i + 1 < n and src[i + 1] == "\\":
                # Skip past the backslash and the escaped character (critical for `'\''`!).
                j = i + 3 if i + 2 < n else i + 2
                while j < n and src[j] != "'" and src[j] != "\n":
                    j += 1
                if j < n and src[j] == "'":
                    i = j + 1
                    continue
            elif i + 2 < n and src[i + 1] != "\n" and src[i + 2] == "'":
                i += 3
                continue
            i += 1
            continue

        # Raw identifier prefix `r#ident`: emit the underlying identifier.
        if ch == "r" and i + 1 < n and src[i + 1] == "#" and i + 2 < n and is_ident_start(src[i + 2]):
            i += 2
            start = i
            while i < n and is_ident_continue(src[i]):
                i += 1
            tokens.append((line, "ident", src[start:i]))
            continue

        if is_ident_start(ch):
            start = i
            while i < n and is_ident_continue(src[i]):
                i += 1
            tokens.append((line, "ident", src[start:i]))
            continue

        if ch in "()[]{},":
            tokens.append((line, "punct", ch))
        i += 1

    return tokens


def find_rust_violations(src: str) -> list[tuple[int, str]]:
    """Returns `(line_no, reason)` for forbidden `unsafe` tokens in Rust source."""
    tokens = scan_rust_tokens(src)
    violations: list[tuple[int, str]] = []
    # Track enclosing `ident(` frames so `#![forbid(dead_code, rust::unsafe_code)]` is allowed
    # while `#[allow(unsafe_code)]`, `#[warn(unsafe_code)]`, `#[expect(unsafe_code)]` are rejected.
    paren_stack: list[str] = []
    for idx, (line, kind, tok) in enumerate(tokens):
        if kind == "punct":
            if tok == "(":
                prev_ident = tokens[idx - 1][2] if idx > 0 and tokens[idx - 1][1] == "ident" else ""
                paren_stack.append(prev_ident)
            elif tok == ")" and paren_stack:
                paren_stack.pop()
            continue

        if tok == "unsafe":
            violations.append((line, "contains forbidden `unsafe` keyword"))
        elif tok == "unsafe_code":
            enclosing = paren_stack[-1] if paren_stack else ""
            if enclosing != "forbid":
                violations.append(
                    (line, f"contains non-forbid `unsafe_code` directive (enclosing call: `{enclosing}`)")
                )
    return violations


def is_forbid_setting(val: object) -> bool:
    if val == "forbid":
        return True
    return isinstance(val, dict) and val.get("level") == "forbid"


def check_manifests(root: pathlib.Path) -> list[str]:
    errors: list[str] = []
    root_toml = root / "Cargo.toml"
    data = tomllib.loads(root_toml.read_text(encoding="utf-8"))
    ws_unsafe = data.get("workspace", {}).get("lints", {}).get("rust", {}).get("unsafe_code")
    if not is_forbid_setting(ws_unsafe):
        errors.append(
            f"Cargo.toml: [workspace.lints.rust].unsafe_code must be \"forbid\" (got {ws_unsafe!r})"
        )

    for manifest in sorted(root.rglob("Cargo.toml")):
        rel = manifest.relative_to(root)
        if rel == pathlib.Path("Cargo.toml") or should_skip(rel):
            continue
        pkg_data = tomllib.loads(manifest.read_text(encoding="utf-8"))
        if "package" not in pkg_data:
            if "workspace" in pkg_data:
                nested_ws_unsafe = pkg_data.get("workspace", {}).get("lints", {}).get("rust", {}).get("unsafe_code")
                if not is_forbid_setting(nested_ws_unsafe):
                    errors.append(
                        f"{rel.as_posix()}: virtual workspace must set `[workspace.lints.rust] unsafe_code = \"forbid\"`"
                    )
            continue
        lints = pkg_data.get("lints", {})
        is_standalone_ws = "workspace" in pkg_data
        if lints.get("workspace") is True and not is_standalone_ws:
            continue
        rust_unsafe = lints.get("rust", {}).get("unsafe_code")
        if is_forbid_setting(rust_unsafe):
            continue
        errors.append(
            f"{rel.as_posix()}: must set `[lints] workspace = true` or `[lints.rust] unsafe_code = \"forbid\"`"
        )
    return errors


def check_cargo_configs(root: pathlib.Path) -> list[str]:
    errors: list[str] = []
    for name in ("config.toml", "config"):
        for cfg_path in sorted(root.rglob(f".cargo/{name}")):
            rel = cfg_path.relative_to(root)
            if should_skip(rel):
                continue
            cfg_data = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
            flags: list[str] = []

            def collect_flags(node: object) -> None:
                if isinstance(node, dict):
                    for k, v in node.items():
                        if k == "rustflags":
                            if isinstance(v, str):
                                flags.extend(v.split())
                            elif isinstance(v, list):
                                flags.extend(str(item) for item in v)
                        elif k in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS"):
                            raw = v.get("value") if isinstance(v, dict) else v
                            if isinstance(raw, str):
                                sep = "\x1f" if k == "CARGO_ENCODED_RUSTFLAGS" else None
                                flags.extend(raw.split(sep))
                        else:
                            collect_flags(v)
                elif isinstance(node, list):
                    for item in node:
                        collect_flags(item)

            collect_flags(cfg_data)
            joined = " ".join(flags)
            for idx, flag in enumerate(flags):
                if flag == "--cap-lints" or flag.startswith("--cap-lints="):
                    errors.append(f"{rel.as_posix()}: forbids `--cap-lints` in rustflags ({joined!r})")
                if "unsafe_code" in flag or "unsafe-code" in flag:
                    prev = flags[idx - 1] if idx > 0 else ""
                    if not (flag.startswith(("-F", "--forbid")) or prev in ("-F", "--forbid")):
                        errors.append(
                            f"{rel.as_posix()}: forbids non-forbid `unsafe_code` flag in rustflags ({joined!r})"
                        )
    return errors


def check_sources(root: pathlib.Path) -> list[str]:
    errors: list[str] = []
    for rs_file in sorted(root.rglob("*.rs")):
        rel = rs_file.relative_to(root)
        if should_skip(rel):
            continue
        src = rs_file.read_text(encoding="utf-8")
        for line, reason in find_rust_violations(src):
            errors.append(f"{rel.as_posix()}:{line}: {reason}")
    return errors


def run_self_test() -> None:
    # Allowed: comments, string literals, raw strings, forbid(unsafe_code) variants.
    clean = r'''
    #![forbid(unsafe_code)]
    #![forbid(dead_code, rust::unsafe_code)]
    // unsafe { panic!() }
    /* nested /* unsafe fn foo() {} */ still comment unsafe */
    const CSP: &str = "script-src 'unsafe-inline'; unsafe";
    const RAW: &str = r#"unsafe { 1 }"#;
    const CHAR: char = '\'';
    fn match_quotes(c: char) -> bool { matches!(c, '\'' | '"') }
    fn lifetime<'a>(x: &'a str) -> &'a str { x }
    '''
    assert find_rust_violations(clean) == [], f"unexpected violations: {find_rust_violations(clean)}"

    # Rejected cases (including lexer-tricky escaped quotes right before `unsafe`):
    bad_cases = [
        "fn f() { unsafe { 1 }; }",
        "unsafe fn f() {}",
        "unsafe impl Send for Foo {}",
        "unsafe trait Bar {}",
        'unsafe extern "C" { fn foo(); }',
        '#[unsafe(no_mangle)] pub extern "C" fn f() {}',
        "#[allow(unsafe_code)] fn f() {}",
        "#![allow(unsafe_code)]",
        "#[expect(unsafe_code)] fn f() {}",
        "#[warn(dead_code, unsafe_code)] fn f() {}",
        "fn f() { let r#unsafe = 1; }",
        r"""fn f(c: char) { match c { '\''|'"' => { unsafe { 1 }; } _ => {} } }""",
        r"""fn f() { let _ = ('\'','\"'); unsafe { 1 }; }""",
    ]
    for case in bad_cases:
        v = find_rust_violations(case)
        assert v, f"expected violation for: {case!r}"


def main() -> int:
    if "--self-test" in sys.argv[1:]:
        run_self_test()
        print("check_no_unsafe.py self-test passed.")
        return 0

    errors = check_manifests(REPO_ROOT) + check_cargo_configs(REPO_ROOT) + check_sources(REPO_ROOT)
    if errors:
        print('HARD GATE FAILED: `unsafe` Rust code or `unsafe_code = "forbid"` opt-out detected:', file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print('Hard zero-unsafe gate passed: all manifests enforce `unsafe_code = "forbid"` and zero `unsafe` tokens exist.')
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
