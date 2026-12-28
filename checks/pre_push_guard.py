#!/usr/bin/env python3
"""Antigravity lifecycle hook guarding `git push` with invariants and code-review gating.

Handles two events configured in `.agents/hooks.json`:
- `PostToolUse` on `invoke_subagent`: records a diff-fingerprint stamp in
  `<git_dir>/.forup_code_review_stamp.json` when a fresh-context review subagent
  (`research` with review/audit intent) succeeds. Always outputs `{}`.
- `PreToolUse` on `run_command`: on `git push`, runs `uv lock --check`,
  `checks/test_repo_invariants.py`, and verifies that non-trivial diffs have a matching
  fresh-context review stamp for the current conversation and exact file contents.

Never blocks pushes to `main` for branch-protection reasons (PR-only protection is off).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

_SHELL_SPLIT_RE = re.compile(r"&&|\|\||[;|\n]")
_GIT_OPTS_WITH_VALUE = frozenset(
    {"-C", "-c", "--git-dir", "--work-tree", "--namespace", "--exec-path", "--super-prefix"}
)
_EMPTY_TREE_SHA = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
_STAMP_FILENAME = ".forup_code_review_stamp.json"
_REVIEW_TYPES = frozenset({"research"})
_REVIEW_ROLE_RE = re.compile(r"\b(?:review(?:er)?|audit(?:or)?)\b", re.IGNORECASE)
_REVIEW_PROMPT_RE = re.compile(
    r"(?:\bcode[\s-]?review\b|code-review/SKILL\.md)",
    re.IGNORECASE,
)
_TRIVIAL_MAX_FILES = 2
_TRIVIAL_MAX_CHURN = 20
_PROTECTED_PREFIXES = ("packages/", "checks/", ".agents/")


def _find_git_push(cmd_line: str) -> tuple[bool, list[str], str | None, str | None]:
    """Return `(is_push, git_c_dirs, work_tree, git_dir)` for the first `git ... push` segment."""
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
        c_dirs: list[str] = []
        work_tree: str | None = None
        git_dir: str | None = None
        while idx < len(tokens):
            tok = tokens[idx]
            if tok == "--":
                idx += 1
                break
            if tok == "-C" and idx + 1 < len(tokens):
                c_dirs.append(tokens[idx + 1])
                idx += 2
                continue
            if tok.startswith("-C") and len(tok) > 2:
                c_dirs.append(tok[2:])
                idx += 1
                continue
            if tok == "--work-tree" and idx + 1 < len(tokens):
                work_tree = tokens[idx + 1]
                idx += 2
                continue
            if tok.startswith("--work-tree="):
                work_tree = tok.split("=", 1)[1]
                idx += 1
                continue
            if tok == "--git-dir" and idx + 1 < len(tokens):
                git_dir = tokens[idx + 1]
                idx += 2
                continue
            if tok.startswith("--git-dir="):
                git_dir = tok.split("=", 1)[1]
                idx += 1
                continue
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
                return True, c_dirs, work_tree, git_dir
            break
    return False, [], None, None


def _is_git_push_command(cmd_line: str) -> bool:
    """Return True if any shell command segment invokes `git ... push`."""
    is_push, _, _, _ = _find_git_push(cmd_line)
    return is_push


def _emit(payload: dict[str, Any]) -> int:
    sys.stdout.write(json.dumps(payload))
    return 0


def _emit_decision(decision: str, reason: str | None = None) -> int:
    payload: dict[str, str] = {"decision": decision}
    if reason:
        payload["reason"] = reason
    return _emit(payload)


def _git_output(
    repo_root: Path,
    args: list[str],
    *,
    timeout: int = 10,
    strip: bool = True,
) -> str | None:
    try:
        proc = subprocess.run(
            ["git", *args],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired, UnicodeError):
        return None
    if proc.returncode != 0:
        return None
    return proc.stdout.strip() if strip else proc.stdout


def _resolve_git_dir(repo_root: Path) -> Path | None:
    raw = _git_output(repo_root, ["rev-parse", "--git-dir"])
    if not raw:
        return None
    git_dir = Path(raw)
    if not git_dir.is_absolute():
        git_dir = (repo_root / git_dir).resolve()
    return git_dir


def _resolve_toplevel(candidate: Path) -> Path | None:
    if not candidate.is_dir():
        return None
    raw = _git_output(candidate, ["rev-parse", "--show-toplevel"])
    if not raw:
        return None
    return Path(raw).resolve()


def _resolve_repo_root(
    data: dict[str, Any],
    args: dict[str, Any] | None = None,
    *,
    git_c_dirs: list[str] | None = None,
    work_tree: str | None = None,
    git_dir: str | None = None,
) -> Path:
    fallback = Path(__file__).resolve().parent.parent
    cwd_raw: Any = args.get("Cwd") if isinstance(args, dict) else None
    if not isinstance(cwd_raw, str) or not cwd_raw.strip():
        cwd_raw = data.get("cwd")

    base_cwd: Path = fallback
    if isinstance(cwd_raw, str) and cwd_raw.strip():
        p = Path(cwd_raw.strip())
        base_cwd = p.resolve() if p.is_absolute() else (fallback / p).resolve()

    if git_c_dirs or work_tree or git_dir:
        target = base_cwd
        for c_dir in git_c_dirs or []:
            p = Path(c_dir)
            target = (p if p.is_absolute() else (target / p)).resolve()
        if work_tree:
            wt = Path(work_tree)
            target = (wt if wt.is_absolute() else (target / wt)).resolve()
            if git_dir:
                return target
        elif git_dir:
            gd = Path(git_dir)
            gd_path = (gd if gd.is_absolute() else (target / gd)).resolve()
            wt_gitdir_file = gd_path / "gitdir"
            if wt_gitdir_file.is_file():
                try:
                    linked = wt_gitdir_file.read_text(encoding="utf-8").strip()
                    if linked:
                        target = (gd_path / linked).resolve().parent
                except (OSError, UnicodeDecodeError):
                    pass
            elif gd_path.name == ".git" and gd_path.parent.is_dir():
                target = gd_path.parent.resolve()
            else:
                # Explicit custom-named --git-dir: do not silently fall back to an unrelated repo.
                return target
        top = _resolve_toplevel(target)
        if top is not None:
            return top
        # If git -C / --work-tree pointed directly at a work-tree dir with a separate git-dir
        if target.is_dir() and _resolve_git_dir(target) is not None:
            return target
        if work_tree or git_dir:
            return target

    base_top = _resolve_toplevel(base_cwd)
    if base_top is not None:
        return base_top
    return fallback


def _resolve_base_ref(repo_root: Path) -> str:
    base = _git_output(repo_root, ["merge-base", "origin/main", "HEAD"])
    if base:
        return base
    prev = _git_output(repo_root, ["rev-parse", "--verify", "HEAD~1"])
    if prev:
        return prev
    return _EMPTY_TREE_SHA


def _is_protected_path(rel_path: str) -> bool:
    norm = rel_path.replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    norm = norm.lstrip("/")
    if any(norm.startswith(prefix) for prefix in _PROTECTED_PREFIXES):
        return True
    name = norm.rsplit("/", 1)[-1]
    return name == "Dockerfile" or (name.startswith("cloudbuild") and name.endswith(".yaml"))


def _compute_diff_fingerprint(repo_root: Path, base_ref: str | None = None) -> str | None:
    """Hash all changed/untracked file contents relative to `base_ref` (read-only).

    Produces the same digest before `git commit`, after `git commit`, and after a
    conflict-free rebase onto `origin/main`, while immediately changing if any file
    is modified, added, or deleted after review. Returns `None` on git or I/O error.
    """
    ref = base_ref or _resolve_base_ref(repo_root)
    changed_paths: set[str] = set()

    tracked_out = _git_output(
        repo_root,
        ["diff", "--name-only", "-z", "--no-renames", ref],
        strip=False,
    )
    if tracked_out is None:
        return None
    for entry in tracked_out.split("\0"):
        if entry:
            changed_paths.add(entry)

    untracked_out = _git_output(
        repo_root,
        ["ls-files", "--others", "--exclude-standard", "-z"],
        strip=False,
    )
    if untracked_out is None:
        return None
    for entry in untracked_out.split("\0"):
        if entry:
            changed_paths.add(entry)

    hasher = hashlib.sha256()
    for rel_path in sorted(changed_paths):
        full_path = repo_root / rel_path
        hasher.update(rel_path.encode("utf-8"))
        hasher.update(b"\0")
        try:
            if full_path.is_symlink():
                hasher.update(b"SYMLINK:")
                hasher.update(str(full_path.readlink()).encode("utf-8"))
            elif full_path.is_file():
                hasher.update(b"FILE:")
                with full_path.open("rb") as fh:
                    hasher.update(hashlib.file_digest(fh, "sha256").digest())
            else:
                hasher.update(b"DELETED")
        except OSError:
            return None
        hasher.update(b"\n")
    return hasher.hexdigest()


def _is_review_subagent_call(tool_call: dict[str, Any]) -> bool:
    """Return True if an `invoke_subagent` call launches a fresh-context review/audit subagent."""
    if tool_call.get("name") != "invoke_subagent":
        return False
    args = tool_call.get("args")
    if not isinstance(args, dict):
        return False
    subagents = args.get("Subagents")
    if not isinstance(subagents, list):
        return False
    for entry in subagents:
        if not isinstance(entry, dict):
            continue
        type_name = str(entry.get("TypeName") or "").strip().lower()
        if type_name not in _REVIEW_TYPES:
            continue
        role = str(entry.get("Role") or "")
        prompt = str(entry.get("Prompt") or "")
        if _REVIEW_ROLE_RE.search(role) or _REVIEW_PROMPT_RE.search(prompt):
            return True
    return False


def _stamp_path(repo_root: Path) -> Path | None:
    git_dir = _resolve_git_dir(repo_root)
    if git_dir is None:
        return None
    return git_dir / _STAMP_FILENAME


def _write_review_stamp(repo_root: Path, conversation_id: str) -> None:
    target = _stamp_path(repo_root)
    if target is None:
        return
    fingerprint = _compute_diff_fingerprint(repo_root)
    if fingerprint is None:
        return
    payload = {
        "fingerprint": fingerprint,
        "conversationId": conversation_id,
        "recordedAt": dt.datetime.now(dt.UTC).isoformat(),
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(target.parent),
            prefix=".forup_stamp_",
            suffix=".tmp",
            delete=False,
        ) as tmp:
            tmp_path = Path(tmp.name)
            json.dump(payload, tmp, sort_keys=True)
        tmp_path.replace(target)
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def _is_trivial_push(repo_root: Path, base_ref: str) -> bool:
    """Return True only for small, non-protected text-only commits."""
    numstat = _git_output(
        repo_root,
        ["diff", "--numstat", "-z", "--no-renames", base_ref, "HEAD"],
        strip=False,
    )
    if numstat is None:
        return False
    if not numstat:
        return True

    changed_files: list[str] = []
    total_churn = 0
    for record in numstat.split("\0"):
        if not record:
            continue
        parts = record.split("\t", 2)
        if len(parts) != 3 or not parts[2]:
            return False
        added_raw, deleted_raw, rel_path = parts
        changed_files.append(rel_path)
        if _is_protected_path(rel_path):
            return False
        if added_raw == "-" or deleted_raw == "-":
            return False
        try:
            total_churn += int(added_raw) + int(deleted_raw)
        except ValueError:
            return False

    return len(changed_files) <= _TRIVIAL_MAX_FILES and total_churn <= _TRIVIAL_MAX_CHURN


def _check_code_review_gate(repo_root: Path, conversation_id: str) -> str | None:
    """Verify non-trivial pushes have a matching fresh-context code-review stamp."""
    base_ref = _resolve_base_ref(repo_root)
    ahead_raw = _git_output(repo_root, ["rev-list", "--count", f"{base_ref}..HEAD"])
    if ahead_raw is None:
        return (
            "Unable to determine commits ahead of base ref (`git rev-list` failed).\n"
            "Verify repository state before pushing."
        )
    try:
        ahead_count = int(ahead_raw)
    except ValueError:
        return (
            f"Unexpected `git rev-list --count` output: {ahead_raw!r}.\n"
            "Verify repository state before pushing."
        )
    if ahead_count == 0:
        return None

    if _is_trivial_push(repo_root, base_ref):
        return None

    dirty_tracked = _git_output(repo_root, ["diff", "--name-only", "-z", "HEAD"], strip=False)
    if dirty_tracked is None:
        return (
            "Unable to verify working tree matches `HEAD` (`git diff HEAD` failed).\n"
            "Verify repository state before pushing."
        )
    if dirty_tracked:
        return (
            "Uncommitted tracked changes differ from `HEAD`.\n"
            "Commit or discard working-tree/index edits so the reviewed contents match `HEAD` "
            "before pushing."
        )

    stamp_file = _stamp_path(repo_root)
    stamp: dict[str, Any] | None = None
    if stamp_file is not None and stamp_file.is_file():
        try:
            loaded = json.loads(stamp_file.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                stamp = loaded
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            stamp = None

    current_fp = _compute_diff_fingerprint(repo_root, base_ref=base_ref)
    if current_fp is None:
        return (
            "Unable to compute diff fingerprint for code-review verification "
            "(git or file read error).\n"
            "Verify repository state before pushing."
        )

    if stamp is None:
        return (
            "Fresh-context code review required before pushing non-trivial changes.\n"
            "Follow `.agents/skills/code-review/SKILL.md`: spawn a read-only `research` subagent "
            "via `invoke_subagent` on the current diff, address any `[Blocker]`/`[Warning]` "
            "findings, then push again."
        )

    stamp_conv = str(stamp.get("conversationId") or "")
    if not conversation_id or not stamp_conv or stamp_conv != conversation_id:
        return (
            "Existing code-review stamp does not match the current conversation "
            "(missing or different conversationId).\n"
            "Spawn a fresh-context `research` subagent per `.agents/skills/code-review/SKILL.md` "
            "in this conversation before pushing."
        )

    if str(stamp.get("fingerprint") or "") != current_fp:
        return (
            "Code-review stamp is stale (files changed after the last review subagent ran).\n"
            "Re-run a fresh-context `research` subagent per `.agents/skills/code-review/SKILL.md` "
            "on the updated diff before pushing."
        )

    return None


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
    candidate = repo_root / ".venv" / "bin" / "pytest"
    return candidate if candidate.is_file() else None


def _handle_post_tool_use(data: dict[str, Any], repo_root: Path) -> int:
    if data.get("error"):
        return _emit({})
    tool_call = data.get("toolCall")
    if isinstance(tool_call, dict) and _is_review_subagent_call(tool_call):
        conv_id = str(data.get("conversationId") or "")
        if conv_id:
            _write_review_stamp(repo_root, conv_id)
    return _emit({})


def main() -> int:
    try:
        raw = sys.stdin.read()
        data = json.loads(raw) if raw.strip() else {}
    except json.JSONDecodeError:
        return _emit_decision("allow")

    if not isinstance(data, dict):
        return _emit_decision("allow")

    hook_event = str(data.get("hookEventName") or "")
    tool_call = data.get("toolCall") if isinstance(data.get("toolCall"), dict) else None
    tool_name = str(tool_call.get("name") or "") if tool_call is not None else ""

    if hook_event == "PostToolUse" or (not hook_event and tool_name == "invoke_subagent"):
        repo_root = _resolve_repo_root(data)
        return _handle_post_tool_use(data, repo_root)

    if tool_call is None or tool_name != "run_command":
        return _emit_decision("allow")

    args = tool_call.get("args")
    args_dict = args if isinstance(args, dict) else None
    cmd_line = str(args_dict.get("CommandLine") or "") if args_dict is not None else ""
    is_push, git_c_dirs, work_tree, git_dir = _find_git_push(cmd_line)
    if not is_push:
        return _emit_decision("allow")

    repo_root = _resolve_repo_root(
        data,
        args_dict,
        git_c_dirs=git_c_dirs,
        work_tree=work_tree,
        git_dir=git_dir,
    )

    failures: list[str] = []

    uv_err = _run_check(["uv", "lock", "--check"], repo_root)
    if uv_err:
        failures.append(uv_err)

    pytest_bin = _find_pytest(repo_root)
    if pytest_bin is None:
        failures.append(
            "pytest not found in .venv/bin/pytest. "
            "Run `uv sync --frozen --all-packages --extra dev` first."
        )
    else:
        inv_err = _run_check(
            [str(pytest_bin), "checks/test_repo_invariants.py", "-q"],
            repo_root,
        )
        if inv_err:
            failures.append(inv_err)

    conv_id = str(data.get("conversationId") or "")
    review_err = _check_code_review_gate(repo_root, conv_id)
    if review_err:
        failures.append(review_err)

    if failures:
        return _emit_decision(
            "deny",
            "Pre-push invariant check failed. Fix before pushing:\n" + "\n\n".join(failures),
        )
    return _emit_decision("allow")


if __name__ == "__main__":
    raise SystemExit(main())
