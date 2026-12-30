"""Unit tests for `checks.size_guard` shrink-only size and Biome override guardrails."""

from __future__ import annotations

import json
from pathlib import Path

from checks.size_guard import (
    check_biome_grandfathered_paths,
    check_file_size_ratchet,
    check_python_function_size_ratchet,
    collect_python_function_lengths,
    is_prod_logic_path,
)


def _write_lines(path: Path, count: int, line: str = "x = 1") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([line] * count) + "\n", encoding="utf-8")


def _write_py_func(name: str, body_lines: int) -> str:
    body = "\n".join(f"    x{i} = {i}" for i in range(max(1, body_lines - 1)))
    return f"def {name}():\n{body}\n"


def test_is_prod_logic_path_filters_correctly() -> None:
    assert is_prod_logic_path("apps/demo/src/demo/mod.py")
    assert is_prod_logic_path("packages/forup-node-lake/src/httpServer.js")
    assert is_prod_logic_path("checks/review/agent.py")
    assert is_prod_logic_path("./apps/price-chart/src/App.tsx")
    assert is_prod_logic_path("apps/price-chart/historicalStore.js")

    assert not is_prod_logic_path("apps/demo/tests/test_mod.py")
    assert not is_prod_logic_path("apps/price-chart/src/engine/__tests__/math.test.ts")
    assert not is_prod_logic_path("packages/forup-node-lake/test/client.test.js")
    assert not is_prod_logic_path("apps/demo/src/styles/app.css")
    assert not is_prod_logic_path("apps/demo/src/static/index.html")
    assert not is_prod_logic_path("checks/eval_code_review.py")
    assert not is_prod_logic_path("checks/test_size_guard.py")
    assert not is_prod_logic_path("apps/demo/src/vendor/lib.min.js")
    assert not is_prod_logic_path("apps/massive-ingest/examples/run.py")
    assert not is_prod_logic_path("apps/price-chart/dist/bundle.js")
    assert not is_prod_logic_path("apps/demo/src/widget.spec.tsx")
    assert not is_prod_logic_path("docs/helper.py")


def test_file_size_ratchet_enforces_ceiling_growth_and_pruning(tmp_path: Path) -> None:
    _write_lines(tmp_path / "apps/demo/ok.py", 600)
    _write_lines(tmp_path / "apps/demo/too_big.py", 601)
    _write_lines(tmp_path / "apps/demo/legacy_ok.py", 700)
    _write_lines(tmp_path / "apps/demo/legacy_grew.py", 701)
    _write_lines(tmp_path / "apps/demo/legacy_shrunk.py", 600)

    baselines = {
        "max_file_lines": 600,
        "max_python_function_lines": 200,
        "files": {
            "apps/demo/legacy_ok.py": 700,
            "apps/demo/legacy_grew.py": 700,
            "apps/demo/legacy_shrunk.py": 650,
            "apps/demo/legacy_deleted.py": 620,
        },
        "python_functions": {},
    }

    violations = check_file_size_ratchet(tmp_path, baselines)
    assert len(violations) == 4
    joined = "\n".join(violations)
    assert "apps/demo/too_big.py: 601 lines exceeds the 600-line ceiling" in joined
    assert "apps/demo/legacy_grew.py: 701 lines exceeds grandfathered baseline 700 (+1)" in joined
    assert "apps/demo/legacy_shrunk.py: 600 lines is now <= 600; remove stale entry" in joined
    assert "apps/demo/legacy_deleted.py: stale file baseline entry" in joined


def test_collect_python_function_lengths_qualnames_and_duplicates() -> None:
    source = (
        "class Worker:\n"
        "    def run(self):\n"
        "        def helper():\n"
        "            return 1\n"
        "        return helper()\n\n"
        "def dup():\n"
        "    return 1\n\n"
        "def dup():\n"
        "    a = 1\n"
        "    b = 2\n"
        "    return a + b\n"
    )
    lengths = collect_python_function_lengths(source, "worker.py")
    assert lengths["Worker.run"] == 4
    assert lengths["Worker.run.helper"] == 2
    assert lengths["dup"] == 4


def test_python_function_size_ratchet_enforces_ceiling_growth_and_pruning(tmp_path: Path) -> None:
    mod_path = tmp_path / "apps/demo/src/demo/mod.py"
    mod_path.parent.mkdir(parents=True, exist_ok=True)
    mod_path.write_text(
        "\n".join(
            [
                _write_py_func("ok_fn", 200),
                _write_py_func("new_big", 201),
                _write_py_func("legacy_ok", 250),
                _write_py_func("legacy_grew", 251),
                _write_py_func("legacy_shrunk", 200),
                "class C:",
                "    def m(self):",
                "        return 1",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    baselines = {
        "max_file_lines": 600,
        "max_python_function_lines": 200,
        "files": {},
        "python_functions": {
            "apps/demo/src/demo/mod.py::legacy_ok": 250,
            "apps/demo/src/demo/mod.py::legacy_grew": 250,
            "apps/demo/src/demo/mod.py::legacy_shrunk": 240,
            "apps/demo/src/demo/mod.py::legacy_removed": 230,
        },
    }

    violations = check_python_function_size_ratchet(tmp_path, baselines)
    assert len(violations) == 4
    joined = "\n".join(violations)
    assert "apps/demo/src/demo/mod.py::new_big: 201 lines exceeds the 200-line ceiling" in joined
    assert "legacy_grew: 251 lines exceeds grandfathered baseline 250 (+1)" in joined
    assert "legacy_shrunk: 200 lines is now <= 200; remove stale entry" in joined
    assert "legacy_removed: stale Python function baseline entry" in joined


def test_check_biome_grandfathered_paths(tmp_path: Path) -> None:
    existing = tmp_path / "apps/price-chart/historicalStore.js"
    existing.parent.mkdir(parents=True, exist_ok=True)
    existing.write_text("// ok\n", encoding="utf-8")

    biome_cfg = {
        "overrides": [
            {
                "includes": ["**/*.test.*"],
                "linter": {"rules": {"complexity": {"noExcessiveLinesPerFunction": "off"}}},
            },
            {
                "includes": [
                    "**/apps/price-chart/historicalStore.js",
                    "**/apps/price-chart/missing.js",
                ],
                "linter": {"rules": {"complexity": {"noExcessiveLinesPerFunction": "warn"}}},
            },
        ]
    }
    cfg_path = tmp_path / "biome.json"
    cfg_path.write_text(json.dumps(biome_cfg), encoding="utf-8")

    violations = check_biome_grandfathered_paths(tmp_path, cfg_path)
    assert len(violations) == 1
    assert "apps/price-chart/missing.js" in violations[0]

    missing = tmp_path / "apps/price-chart/missing.js"
    missing.write_text("// now exists\n", encoding="utf-8")
    assert check_biome_grandfathered_paths(tmp_path, cfg_path) == []

    obj_cfg = {
        "overrides": [
            {
                "includes": ["apps/price-chart/historicalStore.js", "**/apps/price-chart/gone.js"],
                "linter": {
                    "rules": {
                        "complexity": {
                            "noExcessiveLinesPerFunction": {
                                "level": "warn",
                                "options": {"maxLines": 300},
                            }
                        }
                    }
                },
            }
        ]
    }
    cfg_path.write_text(json.dumps(obj_cfg), encoding="utf-8")
    obj_violations = check_biome_grandfathered_paths(tmp_path, cfg_path)
    assert len(obj_violations) == 2
    assert any("must start with '**/'" in v for v in obj_violations)
    assert any("apps/price-chart/gone.js" in v for v in obj_violations)
