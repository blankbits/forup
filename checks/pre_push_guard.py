#!/usr/bin/env python3
"""Antigravity PreToolUse hook guarding `git push` with fast repo checks.

Reads protojson-style camelCase hook input from stdin and writes a JSON decision
(`{"decision": "allow"}` or `{"decision": "deny", "reason": "..."}`) to stdout.
Never blocks pushes to `main` (PR-only branch protection is intentionally off).
"""

from __future__ import annotations

import json
import re
import shlex
import subprocess
import sys
from pathlib import Path

_SHELL_SPLIT_RE = re.compile(r"&&|\|\||[;|\n]")
_GIT_OPTS_WITH_VALUE = frozenset(
    {"-C", "-c", "--git-dir", "--work-tree", "--namespace", "--exec-path", "--super-prefix"}
)


def _is_git_push_command(cmd_line: str) -> bool:
    """Return True if any shell command segment invokes `git ... push`."""
    for segment in _SHELL_SPLIT_RE.split(cmd_line):
        seg = segment.strip()
        if not seg:
            continue
        try:
            tokens = shlex.split(seg, posix=True)
        except ValueError:
            continue
        # Skip leading KEY=VAL env assignments.
        idx = 0
        while idx < len(tokens) and "=" in tokens[idx] and not tokens[idx].startswith("-"):
            key, _ = tokens[idx].split("=", 1)
            if key.isidentifier():
                idx += 1
                continue
            break
        if idx >= len(tokens):
            continue
        if Path(tokens[idx]).name != "git":
            continue
        idx += 1
        while idx < len(tokens):
            tok = tokens[idx]
            if tok == "--":
                idx += 1
                break
            if tok in _GIT_OPTS_WITH_VALUE:
                idx += 2
                continue
            if any(tok.startswith(f"{opt}=") for opt in _GIT_OPTS_WITH_VALUE):
                idx += 1
                continue
            if tok.startswith("-"):
                idx += 1
                continue
            if tok == "push":
                return True
            break
    return False


def _emit(decision: str, reason: str | None = None) -> int:
    payload: dict[str, str] = {"decision": decision}
    if reason:
        payload["reason"] = reason
    sys.stdout.write(json.dumps(payload))
    return 0


def _run_check(cmd: list[str], cwd: Path) -> str | None:
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
    except FileNotFoundError:
        return f"Required tool not found when running: {' '.join(cmd)}"
    except subprocess.TimeoutExpired:
        return f"Timed out running: {' '.join(cmd)}"
    if proc.returncode != 0:
        output = (proc.stderr or proc.stdout).strip()
        tail = "\n".join(output.splitlines()[-8:]) if output else f"exit code {proc.returncode}"
        return f"`{' '.join(cmd)}` failed:\n{tail}"
    return None


def _find_pytest(repo_root: Path) -> Path | None:
    for candidate in (
        repo_root / ".venv" / "bin" / "pytest",
        repo_root / "packages" / "forup-lake" / ".venv" / "bin" / "pytest",
    ):
        if candidate.is_file():
            return candidate
    return None


def main() -> int:
    try:
        raw = sys.stdin.read()
        data = json.loads(raw) if raw.strip() else {}
    except json.JSONDecodeError:
        return _emit("allow")

    tool_call = data.get("toolCall") if isinstance(data, dict) else None
    if not isinstance(tool_call, dict) or tool_call.get("name") != "run_command":
        return _emit("allow")

    args = tool_call.get("args")
    cmd_line = str(args.get("CommandLine") or "") if isinstance(args, dict) else ""
    if not _is_git_push_command(cmd_line):
        return _emit("allow")

    repo_root = Path(__file__).resolve().parent.parent
    failures: list[str] = []

    uv_err = _run_check(["uv", "lock", "--check"], repo_root)
    if uv_err:
        failures.append(uv_err)

    pytest_bin = _find_pytest(repo_root)
    if pytest_bin is None:
        failures.append(
            "pytest not found in .venv/bin/pytest or packages/forup-lake/.venv/bin/pytest. "
            "Run `uv sync --frozen --all-packages --extra dev` first."
        )
    else:
        inv_err = _run_check(
            [str(pytest_bin), "checks/test_repo_invariants.py", "-q"],
            repo_root,
        )
        if inv_err:
            failures.append(inv_err)

    if failures:
        return _emit(
            "deny",
            "Pre-push invariant check failed. Fix before pushing:\n" + "\n\n".join(failures),
        )
    return _emit("allow")


if __name__ == "__main__":
    raise SystemExit(main())
