"""Shrink-only file and Python routine size guardrails for `blankbits/forup`."""

from __future__ import annotations

import ast
import json
import os
import subprocess
from pathlib import Path
from typing import Any

PROD_ROOT_PREFIXES = ("apps/", "packages/", "checks/")
PROD_LOGIC_EXTS = frozenset({".py", ".js", ".mjs", ".cjs", ".ts", ".tsx", ".jsx"})
EXCLUDED_PATH_TOKENS = (
    "/tests/",
    "/test/",
    "/__tests__/",
    "/examples/",
    "/dist/",
    "/node_modules/",
    ".min.",
)
EXCLUDED_FILENAMES = frozenset({"eval_code_review.py"})
WALK_SKIP_DIRS = frozenset({".git", ".venv", "node_modules", "dist", "__pycache__"})
BASELINE_FILENAME = "checks/size_baselines.json"


def _normalize_rel_path(rel_path: str) -> str:
    norm = rel_path.replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    return norm


def is_prod_logic_path(rel_path: str) -> bool:
    """Return True for tracked production logic files covered by size guardrails."""
    norm = _normalize_rel_path(rel_path)
    if not norm.startswith(PROD_ROOT_PREFIXES):
        return False
    p = Path(norm)
    if p.suffix.lower() not in PROD_LOGIC_EXTS:
        return False
    wrapped = f"/{norm}"
    if any(tok in wrapped for tok in EXCLUDED_PATH_TOKENS):
        return False
    name = p.name
    if name in EXCLUDED_FILENAMES or name.startswith("test_"):
        return False
    return ".test." not in name and ".spec." not in name


def _walk_repo_files(repo_root: Path) -> list[str]:
    found: list[str] = []
    for root, dirnames, filenames in os.walk(repo_root):
        dirnames[:] = sorted(d for d in dirnames if d not in WALK_SKIP_DIRS)
        root_path = Path(root)
        for name in filenames:
            found.append(_normalize_rel_path(str((root_path / name).relative_to(repo_root))))
    return found


def list_prod_logic_files(repo_root: Path) -> list[str]:
    """List sorted, deduplicated production logic files under `apps/`, `packages/`, `checks/`."""
    candidates: list[str]
    try:
        proc = subprocess.run(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
            cwd=str(repo_root),
            capture_output=True,
            check=False,
        )
        if proc.returncode == 0:
            raw = proc.stdout.decode("utf-8", errors="replace")
            candidates = [_normalize_rel_path(p) for p in raw.split("\x00") if p]
        else:
            candidates = _walk_repo_files(repo_root)
    except OSError:
        candidates = _walk_repo_files(repo_root)

    seen: set[str] = set()
    result: list[str] = []
    for rel in candidates:
        if rel in seen or not is_prod_logic_path(rel):
            continue
        if (repo_root / rel).is_file():
            seen.add(rel)
            result.append(rel)
    return sorted(result)


def count_file_lines(path: Path) -> int:
    """Count total lines in a text file using `splitlines()`."""
    return len(path.read_text(encoding="utf-8", errors="replace").splitlines())


def collect_python_function_lengths(source: str, filename: str) -> dict[str, int]:
    """Return `{qualname: line_count}` for every Python function/method/nested def."""
    tree = ast.parse(source, filename=filename)
    lengths: dict[str, int] = {}

    def _visit(node: ast.AST, prefix: tuple[str, ...]) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                _visit(child, (*prefix, child.name))
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                qn = ".".join((*prefix, child.name))
                span = (child.end_lineno or child.lineno) - child.lineno + 1
                prev = lengths.get(qn, 0)
                if span > prev:
                    lengths[qn] = span
                _visit(child, (*prefix, child.name))
            else:
                _visit(child, prefix)

    _visit(tree, ())
    return lengths


def _validate_positive_int(data: dict[str, Any], key: str, path: Path) -> int:
    val = data.get(key)
    if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
        raise ValueError(f"{path}: {key!r} must be a positive integer")
    return val


def _validate_baseline_map(data: dict[str, Any], key: str, limit: int, path: Path) -> dict[str, int]:
    raw = data.get(key)
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: {key!r} must be an object mapping entry -> max line count")
    out: dict[str, int] = {}
    for entry, val in raw.items():
        if not isinstance(entry, str) or not entry:
            raise ValueError(f"{path}: {key!r} contains invalid key {entry!r}")
        if isinstance(val, bool) or not isinstance(val, int) or val <= limit:
            raise ValueError(f"{path}: {key}[{entry!r}]={val!r} must be an int > {limit}")
        out[entry] = val
    return out


def load_size_baselines(path: Path) -> dict[str, Any]:
    """Load and validate `checks/size_baselines.json`."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: expected JSON object")
    required = {"max_file_lines", "max_python_function_lines", "files", "python_functions"}
    missing = sorted(required - set(raw))
    if missing:
        raise ValueError(f"{path}: missing required keys {missing}")
    max_file = _validate_positive_int(raw, "max_file_lines", path)
    max_fn = _validate_positive_int(raw, "max_python_function_lines", path)
    return {
        "max_file_lines": max_file,
        "max_python_function_lines": max_fn,
        "files": _validate_baseline_map(raw, "files", max_file, path),
        "python_functions": _validate_baseline_map(raw, "python_functions", max_fn, path),
    }


def check_file_size_ratchet(
    repo_root: Path,
    baselines: dict[str, Any],
    *,
    files: list[str] | None = None,
) -> list[str]:
    """Enforce `<= max_file_lines` for new files and shrink-only caps for grandfathered files."""
    active = sorted(files) if files is not None else list_prod_logic_files(repo_root)
    active_set = set(active)
    limit: int = baselines["max_file_lines"]
    grandfathered: dict[str, int] = baselines["files"]
    violations: list[str] = []

    for rel in active:
        n = count_file_lines(repo_root / rel)
        if rel in grandfathered:
            cap = grandfathered[rel]
            if n > cap:
                violations.append(
                    f"{rel}: {n} lines exceeds grandfathered baseline {cap} (+{n - cap}); "
                    "split or trim instead of growing this file."
                )
            elif n <= limit:
                violations.append(
                    f"{rel}: {n} lines is now <= {limit}; remove stale entry from "
                    f"{BASELINE_FILENAME} to lock in the shrinkage win."
                )
        elif n > limit:
            violations.append(
                f"{rel}: {n} lines exceeds the {limit}-line ceiling for production logic files; "
                "split into smaller cohesive modules."
            )

    for rel in sorted(grandfathered):
        if rel not in active_set:
            violations.append(
                f"{rel}: stale file baseline entry (missing/removed/non-prod); "
                f"remove it from {BASELINE_FILENAME}."
            )
    return violations


def check_python_function_size_ratchet(
    repo_root: Path,
    baselines: dict[str, Any],
    *,
    files: list[str] | None = None,
) -> list[str]:
    """Enforce `<= max_python_function_lines` for new defs and shrink-only caps for grandfathered ones."""
    active = sorted(files) if files is not None else list_prod_logic_files(repo_root)
    limit: int = baselines["max_python_function_lines"]
    grandfathered: dict[str, int] = baselines["python_functions"]
    observed: dict[str, int] = {}
    violations: list[str] = []

    for rel in active:
        if not rel.endswith(".py"):
            continue
        source = (repo_root / rel).read_text(encoding="utf-8", errors="replace")
        try:
            lengths = collect_python_function_lengths(source, rel)
        except SyntaxError as exc:
            violations.append(f"{rel}: syntax error while checking function lengths: {exc}")
            continue
        for qn, span in lengths.items():
            observed[f"{rel}::{qn}"] = span

    for key, span in sorted(observed.items()):
        if key in grandfathered:
            cap = grandfathered[key]
            if span > cap:
                violations.append(
                    f"{key}: {span} lines exceeds grandfathered baseline {cap} (+{span - cap}); "
                    "decompose instead of growing this function."
                )
            elif span <= limit:
                violations.append(
                    f"{key}: {span} lines is now <= {limit}; remove stale entry from "
                    f"{BASELINE_FILENAME} to lock in the shrinkage win."
                )
        elif span > limit:
            violations.append(
                f"{key}: {span} lines exceeds the {limit}-line ceiling for Python functions; "
                "extract cohesive helpers."
            )

    for key in sorted(grandfathered):
        if key not in observed:
            violations.append(
                f"{key}: stale Python function baseline entry (removed/renamed); "
                f"remove it from {BASELINE_FILENAME}."
            )
    return violations


def check_biome_grandfathered_paths(
    repo_root: Path,
    biome_json_path: Path | None = None,
) -> list[str]:
    """Verify every `**/` path in Biome's `noExcessiveLinesPerFunction: warn` overrides exists."""
    cfg_path = biome_json_path or (repo_root / "biome.json")
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    overrides = cfg.get("overrides", [])
    violations: list[str] = []
    for override in overrides:
        if not isinstance(override, dict):
            continue
        rule = (
            override.get("linter", {})
            .get("rules", {})
            .get("complexity", {})
            .get("noExcessiveLinesPerFunction")
        )
        is_warn = rule == "warn" or (isinstance(rule, dict) and rule.get("level") == "warn")
        if not is_warn:
            continue
        for pattern in override.get("includes", []):
            if not isinstance(pattern, str) or not pattern.startswith("**/"):
                violations.append(
                    f"biome.json: grandfathered size override pattern {pattern!r} must start with '**/'"
                )
                continue
            rel = pattern[3:]
            if not (repo_root / rel).is_file():
                violations.append(
                    f"biome.json: stale grandfathered override pattern {pattern!r} "
                    f"({rel} does not exist)."
                )
    return violations
