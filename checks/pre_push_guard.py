#!/usr/bin/env python3
"""Antigravity PreToolUse hook guarding `git push` with fast repo checks.

Reads protojson-style camelCase hook input from stdin and writes a JSON decision
(`{"decision": "allow"}` or `{"decision": "deny", "reason": "..."}`) to stdout.
Never blocks pushes to `main` (PR-only branch protection is intentionally off).
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

_GIT_PUSH_RE = re.compile(r"(?:^|[;&|(\s])git(?:\s+[^\n;&|]*)?\s+push(?:\s|$)")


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
        return None
    except subprocess.TimeoutExpired:
        return f"Timed out running: {' '.join(cmd)}"
    if proc.returncode != 0:
        output = (proc.stderr or proc.stdout).strip()
        tail = "\n".join(output.splitlines()[-8:]) if output else f"exit code {proc.returncode}"
        return f"`{' '.join(cmd)}` failed:\n{tail}"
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
    if not _GIT_PUSH_RE.search(cmd_line):
        return _emit("allow")

    repo_root = Path(__file__).resolve().parent.parent
    failures: list[str] = []

    uv_err = _run_check(["uv", "lock", "--check"], repo_root)
    if uv_err:
        failures.append(uv_err)

    pytest_bin = repo_root / ".venv" / "bin" / "pytest"
    if pytest_bin.is_file():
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
