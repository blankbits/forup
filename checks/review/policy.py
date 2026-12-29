"""Declarative review policy loading, validation, and path predicates (no global mutable state)."""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

POLICY_REL_PATH = "checks/review_policy.json"
_MODEL_ID_RE = re.compile(r"^[a-zA-Z0-9._-]+$")
_LOCKBOX_PATH_RE = re.compile(r"(?:^|/)(?:year=2025|date=2025-\d{2}-\d{2}|lockbox_2025)(?:/|\.|$)", re.IGNORECASE)
_LOCKBOX_YEAR_FILE_RE = re.compile(r"(?:^|[/_-])2025(?:[-_/.]|$)")
_DATA_EXTENSIONS = (".parquet", ".csv", ".csv.gz", ".tsv", ".tsv.gz", ".jsonl", ".jsonl.gz", ".feather", ".arrow", ".duckdb", ".duckdb.wal")
_POLICY_TOP_KEYS = {"models", "size_caps", "diff_limits", "delta_limits", "gate_globs", "high_risk_globs", "generated_globs", "secret_globs", "secret_allow_globs", "lockbox_patterns"}


def strip_rel_prefix(rel_posix: str) -> str:
    norm = rel_posix.replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    return norm.lstrip("/")


def glob_to_regex(pattern: str, *, ignore_case: bool = False) -> re.Pattern[str]:
    norm = pattern.replace("\\", "/")
    out: list[str] = ["^"]
    i, n = 0, len(norm)
    while i < n:
        if norm.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
        elif norm.startswith("**", i):
            out.append(".*")
            i += 2
        elif norm[i] == "*":
            out.append("[^/]*")
            i += 1
        elif norm[i] == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(norm[i]))
            i += 1
    out.append(r"\Z")
    flags = re.DOTALL | (re.IGNORECASE if ignore_case else 0)
    return re.compile("".join(out), flags)


@dataclass(frozen=True)
class ReviewPolicy:
    fast_model: str
    deep_model: str
    max_added_lines: int
    max_files: int
    max_diff_bytes: int
    max_prepack_file_bytes: int
    max_prepack_file_lines: int
    delta_max_churn: int
    delta_max_files: int
    gate_res: tuple[re.Pattern[str], ...]
    high_risk_res: tuple[re.Pattern[str], ...]
    generated_res: tuple[re.Pattern[str], ...]
    secret_res: tuple[re.Pattern[str], ...]
    secret_allow_res: tuple[re.Pattern[str], ...]
    lockbox_path_re: re.Pattern[str]
    lockbox_year_file_re: re.Pattern[str]
    data_extensions: tuple[str, ...]


def compile_policy(raw: dict[str, Any]) -> ReviewPolicy:
    def _chk(obj: dict[str, Any], allowed: set[str], label: str) -> None:
        if extra := sorted(set(obj) - allowed):
            raise ValueError(f"Unexpected keys in {label}: {', '.join(extra)}")

    def _dict(obj: dict[str, Any], key: str, allowed: set[str]) -> dict[str, Any]:
        val = obj.get(key)
        if not isinstance(val, dict):
            raise ValueError(f"review_policy.{key} must be an object.")
        _chk(val, allowed, f"review_policy.{key}")
        return val

    def _str(obj: dict[str, Any], key: str, label: str) -> str:
        val = obj.get(key)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"{label}.{key} must be a non-empty string.")
        return val.strip()

    def _model(obj: dict[str, Any], key: str) -> str:
        val = _str(obj, key, "models")
        if not _MODEL_ID_RE.match(val):
            raise ValueError(f"models.{key} contains invalid characters: {val!r}")
        return val

    def _pos_int(obj: dict[str, Any], key: str, label: str) -> int:
        val = obj.get(key)
        if isinstance(val, bool) or not isinstance(val, int) or val < 1:
            raise ValueError(f"{label}.{key} must be a positive integer.")
        return val

    def _slist(obj: dict[str, Any], key: str, *, allow_empty: bool = False) -> list[str]:
        val = obj.get(key)
        if not isinstance(val, list) or (not allow_empty and not val) or not all(isinstance(x, str) and x.strip() for x in val):
            raise ValueError(f"review_policy.{key} must be a list of non-empty strings.")
        return [x.strip() for x in val]

    _chk(raw, _POLICY_TOP_KEYS, "review_policy")
    models = _dict(raw, "models", {"fast", "deep"})
    caps = _dict(raw, "size_caps", {"max_added_lines", "max_files"})
    diff_lim = _dict(raw, "diff_limits", {"max_diff_bytes", "max_prepack_file_bytes", "max_prepack_file_lines"})
    delta_lim = _dict(raw, "delta_limits", {"max_churn", "max_files"})
    lockbox = _dict(raw, "lockbox_patterns", {"path_regex", "year_file_regex", "data_extensions"})
    try:
        lb_path_re = re.compile(_str(lockbox, "path_regex", "lockbox_patterns"), re.IGNORECASE)
        lb_year_re = re.compile(_str(lockbox, "year_file_regex", "lockbox_patterns"))
    except re.error as exc:
        raise ValueError(f"Invalid regex in review_policy.lockbox_patterns: {exc}") from exc
    return ReviewPolicy(
        fast_model=_model(models, "fast"), deep_model=_model(models, "deep"),
        max_added_lines=_pos_int(caps, "max_added_lines", "size_caps"),
        max_files=_pos_int(caps, "max_files", "size_caps"),
        max_diff_bytes=_pos_int(diff_lim, "max_diff_bytes", "diff_limits"),
        max_prepack_file_bytes=_pos_int(diff_lim, "max_prepack_file_bytes", "diff_limits"),
        max_prepack_file_lines=_pos_int(diff_lim, "max_prepack_file_lines", "diff_limits"),
        delta_max_churn=_pos_int(delta_lim, "max_churn", "delta_limits"),
        delta_max_files=_pos_int(delta_lim, "max_files", "delta_limits"),
        gate_res=tuple(glob_to_regex(g) for g in _slist(raw, "gate_globs")),
        high_risk_res=tuple(glob_to_regex(g) for g in _slist(raw, "high_risk_globs")),
        generated_res=tuple(glob_to_regex(g) for g in _slist(raw, "generated_globs", allow_empty=True)),
        secret_res=tuple(glob_to_regex(g, ignore_case=True) for g in _slist(raw, "secret_globs")),
        secret_allow_res=tuple(glob_to_regex(g, ignore_case=True) for g in _slist(raw, "secret_allow_globs", allow_empty=True)),
        lockbox_path_re=lb_path_re, lockbox_year_file_re=lb_year_re,
        data_extensions=tuple(e.lower() for e in _slist(lockbox, "data_extensions")),
    )


DEFAULT_POLICY = compile_policy({
    "models": {"fast": "gemini-helium", "deep": "gemini-4-neon"},
    "size_caps": {"max_added_lines": 1200, "max_files": 30},
    "diff_limits": {"max_diff_bytes": 250_000, "max_prepack_file_bytes": 200_000, "max_prepack_file_lines": 600},
    "delta_limits": {"max_churn": 250, "max_files": 10},
    "gate_globs": ["checks/**", ".agents/skills/code-review/**", "AGENTS.md", "**/AGENTS.md", ".gitattributes", "biome.json", "pyproject.toml", "apps/*/pyproject.toml", "apps/*/package.json", "**/cloudbuild*.yaml"],
    "high_risk_globs": ["packages/**", ".agents/**", "deploy/**", "**/deploy/**", "**/Dockerfile", "**/Dockerfile.*", "**/catalog/datasets.yaml"],
    "generated_globs": ["uv.lock", "apps/price-chart/bun.lock", "apps/price-ladder-viewer/bun.lock", "docs/data-catalog.md"],
    "secret_globs": ["**/.env", "**/.env.*", "**/.npmrc", "**/.envrc", "**/*.secrets.yaml", "**/*.secrets.yml", "**/*.pem", "**/*.key", "**/*.p12", "**/service-account*.json", "**/*credentials*.json"],
    "secret_allow_globs": ["**/.env.example"],
    "lockbox_patterns": {"path_regex": _LOCKBOX_PATH_RE.pattern, "year_file_regex": _LOCKBOX_YEAR_FILE_RE.pattern, "data_extensions": list(_DATA_EXTENSIONS)},
})


def _git_text(repo_root: Path, args: list[str]) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            ["git", *args], cwd=str(repo_root), capture_output=True,
            text=True, encoding="utf-8", errors="replace", timeout=30, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return -1, "", str(exc)
    return proc.returncode, proc.stdout, proc.stderr.strip()


def read_trusted_file(repo_root: Path, rubric_ref: str, rel_path: str) -> str | None:
    if rubric_ref:
        rc, stdout, _ = _git_text(repo_root, ["show", f"{rubric_ref}:{rel_path}"])
        return stdout if rc == 0 else None
    parts = [p for p in strip_rel_prefix(rel_path).split("/") if p]
    if not parts or any(p in (".", "..") for p in parts):
        return None
    full = repo_root.joinpath(*parts)
    if full.is_symlink() or not full.is_file():
        return None
    if not full.resolve().is_relative_to(repo_root.resolve()):
        return None
    return full.read_text(encoding="utf-8", errors="replace")


def load_review_policy(repo_root: Path, rubric_ref: str) -> ReviewPolicy:
    if rubric_ref:
        rc, stdout, stderr = _git_text(repo_root, ["show", f"{rubric_ref}:{POLICY_REL_PATH}"])
        if rc != 0:
            if "does not exist in" in stderr or "exists on disk, but not in" in stderr:
                return DEFAULT_POLICY
            raise RuntimeError(f"Failed to read {POLICY_REL_PATH} from {rubric_ref}: {stderr}")
        raw_text: str | None = stdout
    else:
        raw_text = read_trusted_file(repo_root, "", POLICY_REL_PATH)
    if raw_text is None:
        return DEFAULT_POLICY
    parsed = json.loads(raw_text)
    if not isinstance(parsed, dict):
        raise ValueError(f"{POLICY_REL_PATH} must contain a JSON object.")
    return compile_policy(parsed)


def is_lockbox_data_path(rel_posix: str, policy: ReviewPolicy) -> bool:
    norm = rel_posix.replace("\\", "/")
    candidates = (norm, norm.replace("\r", "").replace("\n", "")) if ("\r" in norm or "\n" in norm) else (norm,)
    for cand in candidates:
        if policy.lockbox_path_re.search(cand):
            return True
        if cand.lower().endswith(policy.data_extensions) and bool(policy.lockbox_year_file_re.search(cand)):
            return True
    return False


def is_secret_path(rel_posix: str, policy: ReviewPolicy) -> bool:
    norm = strip_rel_prefix(rel_posix)
    if any(rx.match(norm) for rx in policy.secret_allow_res):
        return False
    return any(rx.match(norm) for rx in policy.secret_res)


def is_redacted_path(rel_posix: str, policy: ReviewPolicy) -> bool:
    return is_secret_path(rel_posix, policy) or is_lockbox_data_path(rel_posix, policy)


def is_generated_or_lockfile(rel_posix: str, policy: ReviewPolicy) -> bool:
    norm = strip_rel_prefix(rel_posix)
    return any(rx.match(norm) for rx in policy.generated_res)


def is_generated_entry(rel_posix: str, rename_sources: dict[str, str], policy: ReviewPolicy) -> bool:
    if not is_generated_or_lockfile(rel_posix, policy):
        return False
    old = rename_sources.get(rel_posix)
    return old is None or is_generated_or_lockfile(old, policy)


def is_gate_path(rel_posix: str, policy: ReviewPolicy) -> bool:
    norm = strip_rel_prefix(rel_posix)
    return any(rx.match(norm) for rx in policy.gate_res)


def is_high_risk_path(rel_posix: str, policy: ReviewPolicy) -> bool:
    norm = strip_rel_prefix(rel_posix)
    if is_gate_path(norm, policy):
        return True
    return any(rx.match(norm) for rx in policy.high_risk_res)


def compute_rubric_sha(repo_root: Path, rubric_ref: str) -> str:
    h = hashlib.sha256()
    for rel_path in (".agents/skills/code-review/RUBRIC.md", "checks/ci_code_review.py", "checks/review", POLICY_REL_PATH):
        if rubric_ref:
            rc, blob_sha, _ = _git_text(repo_root, ["rev-parse", f"{rubric_ref}:{rel_path}"])
            digest = blob_sha.strip() if rc == 0 and blob_sha.strip() else "MISSING"
        elif rel_path == "checks/review":
            pkg_dir = repo_root / rel_path
            if pkg_dir.is_dir():
                sub = hashlib.sha256()
                for py_file in sorted(pkg_dir.glob("*.py")):
                    sub.update(f"{py_file.name}:{hashlib.sha256(py_file.read_bytes()).hexdigest()}\n".encode())
                digest = sub.hexdigest()
            else:
                digest = "MISSING"
        else:
            full = repo_root / rel_path
            digest = hashlib.sha256(full.read_bytes()).hexdigest() if full.is_file() else "MISSING"
        h.update(f"{rel_path}:{digest}\n".encode())
    # Hash root and all nested AGENTS.md files so app guideline edits invalidate delta reviews.
    agents_sub = hashlib.sha256()
    if rubric_ref:
        rc, tree_out, _ = _git_text(repo_root, ["-c", "core.quotepath=false", "ls-tree", "-r", "-z", rubric_ref])
        if rc == 0 and tree_out:
            rows: list[tuple[str, str]] = []
            for entry in tree_out.split("\x00"):
                if "\t" not in entry:
                    continue
                meta_s, p = entry.split("\t", 1)
                if p == "AGENTS.md" or p.endswith("/AGENTS.md"):
                    parts = meta_s.split()
                    if len(parts) >= 3:
                        rows.append((p, parts[2]))
            for p, oid in sorted(rows):
                agents_sub.update(f"{p}:{oid}\n".encode())
    else:
        skip = {".git", ".venv", "node_modules"}
        found: list[tuple[str, Path]] = []
        for f in repo_root.rglob("AGENTS.md"):
            rel = f.relative_to(repo_root)
            if not (set(rel.parts) & skip) and f.is_file() and not f.is_symlink():
                found.append((rel.as_posix(), f))
        for rel_p, f in sorted(found):
            agents_sub.update(f"{rel_p}:{hashlib.sha256(f.read_bytes()).hexdigest()}\n".encode())
    h.update(f"AGENTS.md*:{agents_sub.hexdigest()}\n".encode())
    return h.hexdigest()[:16]
