#!/usr/bin/env python3
"""Server-side mandatory PR code review agent CLI powered by Vertex AI Gemini.

Executed by Cloud Build (`forup-pr-code-review`) on every PR targeting `main`
and enforced as a required status check by the GitHub Ruleset on `main`.

Uses Python 3.11+ stdlib only (zero extra PyPI dependencies) and fails closed
(non-zero exit code) on any `[Blocker]` finding, oversized PR, missing diff,
API error, or unsubmitted verdict.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

_PARENT_DIR = str(Path(__file__).resolve().parent.parent)
if _PARENT_DIR not in sys.path:
    sys.path.insert(0, _PARENT_DIR)

from checks.review.agent import DEFAULT_REPO_SLUG, preflight_review, run_review  # noqa: E402
from checks.review.git_tools import run_git  # noqa: E402
from checks.review.github import HEX_SHA_RE, maybe_post_comment  # noqa: E402
from checks.review.render import format_error_report, log_event  # noqa: E402

_DEFAULT_PROJECT = "blankbits"
_DEFAULT_LOCATION = "global"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Server-side Vertex AI PR code review gate.")
    parser.add_argument("--base-ref", default="origin/main")
    parser.add_argument("--pr-sha", default="HEAD")
    parser.add_argument("--rubric-ref", default="origin/main")
    parser.add_argument("--repo-root", default="")
    parser.add_argument("--max-turns", type=int, default=0)
    parser.add_argument("--max-added-lines", type=int, default=0)
    parser.add_argument("--max-files", type=int, default=0)
    parser.add_argument("--pr-number", default="")
    parser.add_argument("--repo-slug", default=DEFAULT_REPO_SLUG)
    parser.add_argument("--preflight", action="store_true", help="Print local JSON preflight summary without LLM or network calls.")
    args = parser.parse_args(argv)

    repo_root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parent.parent
    project = os.environ.get("GCP_PROJECT", _DEFAULT_PROJECT).strip() or _DEFAULT_PROJECT
    location = os.environ.get("FORUP_REVIEW_LOCATION", _DEFAULT_LOCATION).strip() or _DEFAULT_LOCATION
    quota_project = os.environ.get("FORUP_REVIEW_QUOTA_PROJECT", "").strip()
    pr_number = int(args.pr_number) if str(args.pr_number).strip().isdigit() else 0

    if args.preflight:
        try:
            summary = preflight_review(
                repo_root=repo_root, base_ref=args.base_ref, head_ref=args.pr_sha,
                rubric_ref=args.rubric_ref,
                max_added_lines=args.max_added_lines if args.max_added_lines > 0 else None,
                max_files=args.max_files if args.max_files > 0 else None,
            )
            sys.stdout.write(json.dumps(summary, indent=2) + "\n")
            return 0 if summary["ok"] else 1
        except Exception as exc:  # noqa: BLE001
            sys.stdout.write(json.dumps({"ok": False, "reason": str(exc)}, indent=2) + "\n")
            return 1

    try:
        return run_review(
            repo_root=repo_root, base_ref=args.base_ref, head_ref=args.pr_sha,
            rubric_ref=args.rubric_ref, project=project, location=location,
            max_added_lines=args.max_added_lines if args.max_added_lines > 0 else None,
            max_files=args.max_files if args.max_files > 0 else None,
            max_turns_override=args.max_turns if args.max_turns > 0 else None,
            quota_project=quota_project, pr_number=pr_number, repo_slug=args.repo_slug,
        )
    except Exception as exc:  # noqa: BLE001 - fail closed and overwrite stale PASS comment on any crash
        log_event("review_error", severity="ERROR", pr_number=pr_number, error=str(exc))
        head_sha = ""
        rc, sha_out, _ = run_git(repo_root, ["rev-parse", args.pr_sha])
        if rc == 0 and HEX_SHA_RE.match(sha_out):
            head_sha = sha_out
        maybe_post_comment(
            args.repo_slug, pr_number, format_error_report(exc_msg=str(exc), head_sha=head_sha),
            expected_head_sha=head_sha,
        )
        return 1


__all__ = ["main", "preflight_review", "run_review"]

if __name__ == "__main__":
    raise SystemExit(main())
