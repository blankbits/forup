"""Git subprocess helpers, diff stats, path confinement, and read-only repo tools."""

from __future__ import annotations

import concurrent.futures
import json
import re
import subprocess
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from checks.review.policy import (
    ReviewPolicy,
    is_generated_or_lockfile,
    is_lockbox_data_path,
    is_redacted_path,
    is_secret_path,
    strip_rel_prefix,
)

MAX_READ_LINES = 800
MAX_TOOL_BYTES = 64_000
MAX_BLOB_READ_BYTES = 10_000_000
MAX_SEARCH_LINES = 200
MAX_LIST_ENTRIES = 500
REGULAR_BLOB_MODES = frozenset({"100644", "100755"})


@dataclass(frozen=True)
class DiffStatSummary:
    changed_files: list[str]
    non_generated_files: list[str]
    added_lines: int
    deleted_lines: int
    stat_text: str
    rename_sources: dict[str, str] = field(default_factory=dict)


def run_git(repo_root: Path, args: list[str], *, timeout: int = 30, strip: bool = True) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            ["git", *args], cwd=str(repo_root), capture_output=True,
            text=True, encoding="utf-8", errors="replace", timeout=timeout, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return -1, "", str(exc)
    stdout = proc.stdout.strip() if strip else proc.stdout
    return proc.returncode, stdout, proc.stderr.strip()


def run_git_bytes(repo_root: Path, args: list[str], *, timeout: int = 30) -> tuple[int, bytes, str]:
    try:
        proc = subprocess.run(
            ["git", *args], cwd=str(repo_root), capture_output=True, timeout=timeout, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return -1, b"", str(exc)
    return proc.returncode, proc.stdout, proc.stderr.decode("utf-8", errors="replace").strip()


def truncate_utf8(text: str, max_bytes: int, notice: str) -> tuple[str, bool]:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text, False
    clipped = encoded[:max_bytes].decode("utf-8", errors="ignore")
    return f"{clipped}\n{notice}", True


def normalize_repo_rel_path(raw_path: str, policy: ReviewPolicy, *, allow_empty: bool = False) -> str:
    if "\x00" in raw_path:
        raise ValueError("Path contains NUL byte.")
    cleaned = raw_path.strip().replace("\\", "/")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    if not cleaned or cleaned == ".":
        if allow_empty:
            return ""
        raise ValueError("Path must not be empty.")
    if cleaned.startswith(":"):
        raise ValueError("Git pathspec magic is not allowed.")
    if cleaned.startswith("/") or re.match(r"^[A-Za-z]:", cleaned):
        raise ValueError("Absolute paths are not allowed.")
    parts = [p for p in cleaned.split("/") if p]
    if any(p == ".." for p in parts):
        raise ValueError("Parent directory traversal ('..') is not allowed.")
    parts = [p for p in parts if p != "."]
    if not parts:
        if allow_empty:
            return ""
        raise ValueError("Path must not be empty.")
    if parts[0] == ".git":
        raise ValueError("Access to .git/ is not allowed.")
    rel_posix = "/".join(parts)
    if is_lockbox_data_path(rel_posix, policy):
        raise ValueError("Access to 2025 OOS lockbox data paths is prohibited.")
    if is_secret_path(rel_posix, policy):
        raise ValueError("Access to secret/env files is not allowed.")
    return rel_posix


def validate_path_glob(path_glob: str, policy: ReviewPolicy) -> str:
    cleaned = path_glob.strip().replace("\\", "/")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    if not cleaned:
        return ""
    if "\x00" in cleaned:
        raise ValueError("path_glob contains NUL byte.")
    if cleaned.startswith(":"):
        raise ValueError("Git pathspec magic is not allowed in path_glob.")
    if cleaned.startswith("/") or re.match(r"^[A-Za-z]:", cleaned):
        raise ValueError("Absolute path_glob is not allowed.")
    parts = [p for p in cleaned.split("/") if p]
    if any(p == ".." for p in parts):
        raise ValueError("Parent traversal ('..') is not allowed in path_glob.")
    if parts and parts[0] == ".git":
        raise ValueError("Searching inside .git/ is not allowed.")
    if not any(ch in cleaned for ch in "*?["):
        normalize_repo_rel_path(cleaned, policy, allow_empty=True)
    return cleaned


def tool_read_file(
    repo_root: Path, head_sha: str, args: dict[str, Any], policy: ReviewPolicy,
    *, max_tool_bytes: int | None = None,
) -> dict[str, Any]:
    limit = MAX_TOOL_BYTES if max_tool_bytes is None else max_tool_bytes
    raw_path = args.get("path")
    if not isinstance(raw_path, str):
        return {"error": "`path` must be a string."}
    try:
        rel_path = normalize_repo_rel_path(raw_path, policy)
    except ValueError as exc:
        return {"error": str(exc)}
    rc, tree_out, stderr = run_git(repo_root, ["--literal-pathspecs", "ls-tree", "-l", "-z", head_sha, "--", rel_path])
    if rc != 0:
        return {"error": stderr or f"git ls-tree failed with exit code {rc}"}
    entries = [e for e in tree_out.split("\x00") if e]
    if not entries:
        return {"error": f"File not found at {head_sha[:12]}: {rel_path}"}
    meta = entries[0].split("\t", 1)[0].split()
    if len(meta) < 4 or meta[1] != "blob" or meta[0] not in REGULAR_BLOB_MODES:
        return {"error": f"Not a regular tracked file (mode={meta[0] if meta else '?'}): {rel_path}"}
    try:
        blob_size = int(meta[3])
    except ValueError:
        return {"error": f"Unable to determine blob size for: {rel_path}"}
    if blob_size > MAX_BLOB_READ_BYTES:
        return {"error": f"File too large to read ({blob_size} bytes > {MAX_BLOB_READ_BYTES}): {rel_path}"}
    start_raw, end_raw = args.get("start_line"), args.get("end_line")
    if isinstance(start_raw, bool) or isinstance(end_raw, bool):
        return {"error": "`start_line` and `end_line` must be integers."}
    try:
        start_line = max(1 if start_raw is None else int(start_raw), 1)
        end_line = start_line + MAX_READ_LINES - 1 if end_raw is None else int(end_raw)
    except (TypeError, ValueError):
        return {"error": "`start_line` and `end_line` must be integers."}
    if end_line < start_line:
        return {"error": "`end_line` must be >= `start_line`."}
    end_line = min(end_line, start_line + MAX_READ_LINES - 1)
    rc, data, stderr = run_git_bytes(repo_root, ["show", f"{head_sha}:{rel_path}"])
    if rc != 0:
        return {"error": stderr or f"Unable to read file at {head_sha[:12]}: {rel_path}"}
    if b"\x00" in data[:4096]:
        return {"error": f"Binary file cannot be displayed as text: {rel_path}"}
    lines = data.decode("utf-8", errors="replace").splitlines()
    total_lines = len(lines)
    if start_line > total_lines:
        return {"path": rel_path, "start_line": start_line, "end_line": total_lines, "total_lines": total_lines, "content": "", "truncated": False}
    numbered = "\n".join(f"{start_line + idx}: {line}" for idx, line in enumerate(lines[start_line - 1 : end_line]))
    numbered, byte_truncated = truncate_utf8(
        numbered, limit, f"... [truncated at {limit} bytes; request a smaller line range]"
    )
    return {"path": rel_path, "start_line": start_line, "end_line": min(end_line, total_lines), "total_lines": total_lines, "content": numbered, "truncated": byte_truncated}


def tool_search_repo(
    repo_root: Path, head_sha: str, args: dict[str, Any], policy: ReviewPolicy,
    *, max_tool_bytes: int | None = None,
) -> dict[str, Any]:
    limit = MAX_TOOL_BYTES if max_tool_bytes is None else max_tool_bytes
    pattern = args.get("pattern")
    if not isinstance(pattern, str) or not pattern:
        return {"error": "`pattern` must be a non-empty string."}
    path_glob_raw = "" if args.get("path_glob") is None else args.get("path_glob")
    if not isinstance(path_glob_raw, str):
        return {"error": "`path_glob` must be a string."}
    literal_raw = False if args.get("literal") is None else args.get("literal")
    if not isinstance(literal_raw, bool):
        return {"error": "`literal` must be a boolean."}
    try:
        safe_glob = validate_path_glob(path_glob_raw, policy)
    except ValueError as exc:
        return {"error": str(exc)}
    mode_flag = "-F" if literal_raw else "-E"
    cmd = ["grep", mode_flag, "-n", "-I", "-z", "--max-count=50", "-e", pattern, head_sha]
    if safe_glob:
        cmd.extend(["--", safe_glob])
    rc, stdout, stderr = run_git(repo_root, cmd, timeout=20, strip=False)
    if rc == 1 and not stdout and not stderr:
        return {"match_count": 0, "truncated": False, "output": ""}
    if rc != 0:
        return {"error": stderr or f"git grep failed with exit code {rc}"}
    sha_prefix = f"{head_sha}:"
    filtered: list[str] = []
    pos, total_len = 0, len(stdout)
    while pos < total_len:
        nul1 = stdout.find("\x00", pos)
        if nul1 < 0:
            break
        nul2 = stdout.find("\x00", nul1 + 1)
        if nul2 < 0:
            break
        nl = stdout.find("\n", nul2 + 1)
        end = total_len if nl < 0 else nl
        path_part = stdout[pos:nul1].removeprefix(sha_prefix)
        lineno = stdout[nul1 + 1 : nul2]
        content = stdout[nul2 + 1 : end].rstrip("\r")
        pos = end + 1
        if is_redacted_path(path_part, policy):
            continue
        filtered.append(f"{path_part}:{lineno}:{content}")
    line_truncated = len(filtered) > MAX_SEARCH_LINES
    shown, byte_truncated = truncate_utf8(
        "\n".join(filtered[:MAX_SEARCH_LINES]), limit, f"... [truncated at {limit} bytes]"
    )
    return {"match_count": len(filtered), "truncated": line_truncated or byte_truncated, "output": shown}


def tool_list_files(repo_root: Path, head_sha: str, args: dict[str, Any], policy: ReviewPolicy) -> dict[str, Any]:
    directory_raw = "" if args.get("directory") is None else args.get("directory")
    if not isinstance(directory_raw, str):
        return {"error": "`directory` must be a string."}
    try:
        rel = normalize_repo_rel_path(directory_raw, policy, allow_empty=True)
    except ValueError as exc:
        return {"error": str(exc)}
    cmd = ["--literal-pathspecs", "ls-tree", "-r", "-z", "--name-only", head_sha]
    if rel:
        cmd.extend(["--", rel])
    rc, stdout, stderr = run_git(repo_root, cmd, timeout=20, strip=False)
    if rc != 0:
        return {"error": stderr or f"git ls-tree failed with exit code {rc}"}
    files = [entry for entry in stdout.split("\x00") if entry and not is_redacted_path(entry, policy)]
    return {"directory": rel or ".", "total": len(files), "truncated": len(files) > MAX_LIST_ENTRIES, "files": files[:MAX_LIST_ENTRIES]}


def parse_numstat_z(numstat_z: str, policy: ReviewPolicy) -> tuple[list[str], int, int, dict[str, str]]:
    tokens = numstat_z.split("\x00")
    changed: list[str] = []
    rename_sources: dict[str, str] = {}
    added_total, deleted_total, idx = 0, 0, 0
    while idx < len(tokens):
        entry = tokens[idx]
        idx += 1
        if not entry:
            continue
        parts = entry.split("\t", 2)
        if len(parts) != 3:
            raise RuntimeError(f"Unexpected git diff --numstat -z record: {entry!r}")
        added_raw, deleted_raw, rel_path = parts
        if not rel_path:
            if idx + 1 >= len(tokens):
                raise RuntimeError("Truncated rename record in git diff --numstat -z")
            old_path, rel_path = tokens[idx], tokens[idx + 1]
            idx += 2
            rename_sources[rel_path] = old_path
        changed.append(rel_path)
        if not is_generated_or_lockfile(rel_path, policy):
            if added_raw != "-":
                added_total += int(added_raw)
            if deleted_raw != "-":
                deleted_total += int(deleted_raw)
    return changed, added_total, deleted_total, rename_sources


def collect_diff_stats(
    repo_root: Path, base_sha: str, head_sha: str, policy: ReviewPolicy,
    *, pathspecs: tuple[str, ...] = (), attr_source: str = "",
) -> DiffStatSummary:
    attr_ref = attr_source or base_sha
    tail = ["--", *(f":(literal){p}" for p in pathspecs)] if pathspecs else []
    rc, numstat_z, stderr = run_git(repo_root, [f"--attr-source={attr_ref}", "diff", "--numstat", "-z", "-M", base_sha, head_sha, *tail], strip=False)
    if rc != 0:
        raise RuntimeError(f"git diff --numstat failed: {stderr}")
    changed_files, added_lines, deleted_lines, rename_sources = parse_numstat_z(numstat_z, policy)
    if not changed_files:
        raise RuntimeError(f"Empty diff between {base_sha[:12]} and {head_sha[:12]}.")
    rc, stat_text, stderr = run_git(repo_root, [f"--attr-source={attr_ref}", "diff", "--stat", "-M", base_sha, head_sha, *tail])
    if rc != 0:
        raise RuntimeError(f"git diff --stat failed: {stderr}")
    non_gen = [p for p in changed_files if not is_generated_or_lockfile(p, policy)]
    return DiffStatSummary(changed_files, non_gen, added_lines, deleted_lines, stat_text, rename_sources)


def weighted_routing_churn(repo_root: Path, base_sha: str, head_sha: str, policy: ReviewPolicy) -> int:
    rc, numstat_z, _ = run_git(repo_root, [f"--attr-source={base_sha}", "diff", "--numstat", "-z", "-M", base_sha, head_sha], strip=False)
    if rc != 0:
        return 0
    tokens = numstat_z.split("\x00")
    total, idx = 0.0, 0
    while idx < len(tokens):
        entry = tokens[idx]
        idx += 1
        if not entry:
            continue
        parts = entry.split("\t", 2)
        if len(parts) != 3:
            continue
        add_raw, del_raw, rel_path = parts
        if not rel_path:
            if idx + 1 >= len(tokens):
                break
            rel_path = tokens[idx + 1]
            idx += 2
        if is_generated_or_lockfile(rel_path, policy):
            continue
        norm = strip_rel_prefix(rel_path)
        is_low_weight = "/tests/" in f"/{norm}" or (norm.lower().endswith(".md") and Path(norm).name.upper() != "AGENTS.MD")
        weight = 0.25 if is_low_weight else 1.0
        adds = int(add_raw) if add_raw != "-" else 0
        dels = int(del_raw) if del_raw != "-" else 0
        total += weight * (adds + 0.5 * dels)
    return int(round(total))


def resolve_shas(repo_root: Path, base_ref: str, head_ref: str) -> tuple[str, str]:
    rc, base_sha, stderr = run_git(repo_root, ["merge-base", base_ref, head_ref])
    if rc != 0 or not base_sha:
        raise RuntimeError(f"git merge-base {base_ref} {head_ref} failed: {stderr}")
    rc, head_sha, stderr = run_git(repo_root, ["rev-parse", head_ref])
    if rc != 0 or not head_sha:
        raise RuntimeError(f"git rev-parse {head_ref} failed: {stderr}")
    return base_sha, head_sha


def execute_read_tools_parallel(
    calls: list[tuple[str, dict[str, Any]]],
    cache: dict[tuple[str, str], dict[str, Any]],
    runner: Callable[[str, dict[str, Any]], dict[str, Any]],
) -> list[dict[str, Any]]:
    results: list[dict[str, Any] | None] = [None] * len(calls)
    in_batch: dict[tuple[str, str], list[int]] = {}
    unique_runs: list[tuple[tuple[str, str], str, dict[str, Any]]] = []
    for idx, (name, args) in enumerate(calls):
        key = (name, json.dumps(args, sort_keys=True, default=str))
        if key in cache:
            results[idx] = cache[key]
        elif key in in_batch:
            in_batch[key].append(idx)
        else:
            in_batch[key] = [idx]
            unique_runs.append((key, name, args))

    def _assign(key: tuple[str, str], res: dict[str, Any]) -> None:
        cache[key] = res
        for idx in in_batch[key]:
            results[idx] = res

    if len(unique_runs) == 1:
        key, name, args = unique_runs[0]
        _assign(key, runner(name, args))
    elif len(unique_runs) > 1:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(unique_runs))) as pool:
            futures = {pool.submit(runner, name, args): key for key, name, args in unique_runs}
            for fut in concurrent.futures.as_completed(futures):
                _assign(futures[fut], fut.result())

    return [r if r is not None else {"error": "Missing tool result."} for r in results]
