"""GitHub PR API helpers, HMAC v2 delta state, sticky comments, and native inline PR reviews."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from checks.review.git_tools import DiffStatSummary, collect_diff_stats, run_git
from checks.review.policy import (
    DEFAULT_POLICY,
    ReviewPolicy,
    is_high_risk_path,
    is_redacted_path,
)

PR_COMMENT_MARKER = "<!-- forup-code-review-report -->"
INLINE_REVIEW_MARKER = "<!-- forup-code-review-inline -->"
PR_STATE_RE = re.compile(r"<!--\s*forup-code-review-state:\s*(\{.*?\})\s*-->")
HEX_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_NEXT_LINK_RE = re.compile(r'<([^>]+)>;\s*rel="next"')
_DIFF_FILE_RE = re.compile(r"^\+\+\+ b/(.+)$")
_DIFF_HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")
_LOCATION_SPAN_RE = re.compile(r"^(.+?):(\d+)(?:-(\d+))?$")
MAX_COMMENT_PAGES = 5
MAX_STATE_BLOCKERS = 10
MAX_STATE_STR_LEN = 2_000
MAX_STATE_FILES = 60
MAX_INLINE_COMMENTS = 15
TRUSTED_COMMENT_ASSOC = frozenset({"OWNER", "MEMBER", "COLLABORATOR"})
TIER_RANK = {"fast": 0, "standard": 1, "deep": 2}


def _is_trusted_review_author(item: dict[str, Any]) -> bool:
    if item.get("author_association") in TRUSTED_COMMENT_ASSOC:
        return True
    trusted_app_id = os.environ.get("FORUP_REVIEW_TRUSTED_APP_ID", "").strip()
    if trusted_app_id:
        app = item.get("performed_via_github_app")
        if isinstance(app, dict) and str(app.get("id") or "") == trusted_app_id:
            return True
    trusted_bot_login = os.environ.get("FORUP_REVIEW_BOT_LOGIN", "").strip().lower()
    if trusted_bot_login:
        user = item.get("user")
        if isinstance(user, dict) and str(user.get("login") or "").lower() == trusted_bot_login:
            return True
    return False


@dataclass(frozen=True)
class DeltaReview:
    prior_head_sha: str
    prior_blockers: list[dict[str, str]]
    delta_stats: DiffStatSummary
    cumulative_churn: int = 0


def _sign_review_state(state_body: dict[str, Any], secret: str) -> str:
    key = hashlib.sha256(f"forup-review-state-v2:{secret}".encode()).digest()
    canonical = json.dumps(state_body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hmac.new(key, canonical, hashlib.sha256).hexdigest()[:24]


def encode_state_comment(state_body: dict[str, Any], secret: str) -> str:
    signed = dict(state_body)
    signed["sig"] = _sign_review_state(state_body, secret)
    raw = json.dumps(signed, sort_keys=True, separators=(",", ":")).replace(">", "\\u003e")
    return f"<!-- forup-code-review-state: {raw} -->"


def verify_and_parse_state(comment_body: str, secret: str) -> dict[str, Any] | None:
    if not secret or not comment_body:
        return None
    for match in reversed(list(PR_STATE_RE.finditer(comment_body))):
        try:
            parsed = json.loads(match.group(1))
        except (json.JSONDecodeError, ValueError):
            continue
        if not isinstance(parsed, dict):
            continue
        sig = parsed.pop("sig", None)
        if not isinstance(sig, str) or len(sig) != 24 or not hmac.compare_digest(_sign_review_state(parsed, secret), sig):
            continue
        if parsed.get("v") != 2 or parsed.get("full_tier") not in TIER_RANK:
            continue
        if not all(isinstance(parsed.get(k), str) and parsed[k] for k in ("base_sha", "head_sha", "rubric_sha", "verdict", "full_tier")):
            continue
        cum_churn = parsed.get("cumulative_churn")
        if isinstance(cum_churn, bool) or not isinstance(cum_churn, int) or cum_churn < 0:
            continue
        blockers, files = parsed.get("blockers"), parsed.get("files")
        if not isinstance(blockers, list) or not all(isinstance(b, dict) and isinstance(b.get("location"), str) and isinstance(b.get("issue"), str) for b in blockers):
            continue
        if not isinstance(files, list) or not all(isinstance(f, str) for f in files):
            continue
        return parsed
    return None


def _clip_state_str(text: str, limit: int = MAX_STATE_STR_LEN) -> str:
    return text if len(text) <= limit else text[: max(0, limit - 1)] + "…"


def format_finding_location(item: dict[str, Any]) -> str:
    loc = item.get("location")
    if isinstance(loc, str) and loc.strip():
        return loc.strip()
    path = str(item.get("path") or "").strip()
    if not path or path == "PR":
        return "PR"
    start, end = item.get("start_line"), item.get("end_line")
    if isinstance(start, int) and not isinstance(start, bool) and start >= 1:
        return f"{path}:{start}-{end}" if isinstance(end, int) and not isinstance(end, bool) and end > start else f"{path}:{start}"
    return path


def build_review_state(
    *, base_sha: str, head_sha: str, rubric_sha: str, passed: bool,
    blockers: list[dict[str, Any]], full_stats: DiffStatSummary,
    full_tier: str = "fast", cumulative_churn: int = 0,
) -> dict[str, Any] | None:
    if len(full_stats.non_generated_files) > MAX_STATE_FILES or len(blockers) > MAX_STATE_BLOCKERS or (not passed and not blockers):
        return None
    return {
        "v": 2,
        "base_sha": base_sha,
        "head_sha": head_sha,
        "rubric_sha": rubric_sha,
        "verdict": "PASS" if passed else "FAIL",
        "full_tier": full_tier if full_tier in TIER_RANK else "deep",
        "cumulative_churn": max(0, cumulative_churn),
        "blockers": [
            {
                "location": _clip_state_str(format_finding_location(b), 300),
                "lens": _clip_state_str(str(b.get("lens", "")), 120),
                "issue": _clip_state_str(str(b.get("issue", ""))),
                "fix": _clip_state_str(str(b.get("fix", ""))),
            }
            for b in blockers
        ],
        "files": sorted(full_stats.non_generated_files),
    }


def _github_headers(github_token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {github_token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "Content-Type": "application/json",
    }


def fetch_pr_metadata(*, repo_slug: str, pr_number: int, github_token: str) -> dict[str, str] | None:
    if pr_number <= 0 or not github_token:
        return None
    url = f"https://api.github.com/repos/{repo_slug}/pulls/{pr_number}"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=_github_headers(github_token)), timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        if not isinstance(data, dict):
            return None
        head_obj = data.get("head")
        head_sha = str(head_obj.get("sha") or "") if isinstance(head_obj, dict) else ""
        return {"title": str(data.get("title") or "").strip(), "body": str(data.get("body") or "").strip(), "head_sha": head_sha.strip()}
    except (OSError, urllib.error.URLError, json.JSONDecodeError, ValueError) as exc:
        sys.stderr.write(f"[ci-review] WARNING: failed to fetch PR metadata: {exc}\n")
        return None


def fetch_pr_comments(*, repo_slug: str, pr_number: int, github_token: str) -> list[dict[str, Any]]:
    if pr_number <= 0 or not github_token:
        return []
    url: str | None = f"https://api.github.com/repos/{repo_slug}/issues/{pr_number}/comments?per_page=100"
    all_comments: list[dict[str, Any]] = []
    try:
        for _ in range(MAX_COMMENT_PAGES):
            if not url:
                break
            with urllib.request.urlopen(urllib.request.Request(url, headers=_github_headers(github_token)), timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                link_hdr = resp.headers.get("Link") or ""
            if isinstance(data, list):
                all_comments.extend(i for i in data if isinstance(i, dict))
            m = _NEXT_LINK_RE.search(link_hdr)
            url = m.group(1) if m else None
        return all_comments
    except (OSError, urllib.error.URLError, json.JSONDecodeError, ValueError) as exc:
        sys.stderr.write(f"[ci-review] WARNING: failed to fetch PR comments: {exc}\n")
        return all_comments


def find_sticky_comment_id(comments: list[dict[str, Any]], github_token: str) -> int | None:
    hmac_match: int | None = None
    trusted_match: int | None = None
    for item in comments:
        cid, body = item.get("id"), item.get("body")
        if not isinstance(cid, int) or not isinstance(body, str) or PR_COMMENT_MARKER not in body:
            continue
        if not _is_trusted_review_author(item):
            continue
        if verify_and_parse_state(body, github_token) is not None:
            if hmac_match is None:
                hmac_match = cid
        elif trusted_match is None:
            trusted_match = cid
    return hmac_match if hmac_match is not None else trusted_match


def upsert_github_pr_comment(
    *, repo_slug: str, pr_number: int, body: str, github_token: str,
    state: dict[str, Any] | None = None,
    existing_comments: list[dict[str, Any]] | None = None,
    expected_head_sha: str = "",
) -> bool:
    if pr_number <= 0 or not github_token:
        return False
    if expected_head_sha:
        meta = fetch_pr_metadata(repo_slug=repo_slug, pr_number=pr_number, github_token=github_token)
        if meta and meta["head_sha"] and meta["head_sha"] != expected_head_sha:
            sys.stderr.write(f"[ci-review] superseded by {meta['head_sha'][:12]}; skipping sticky comment update\n")
            return False
    base_url = f"https://api.github.com/repos/{repo_slug}/issues/{pr_number}/comments"
    headers = _github_headers(github_token)
    try:
        comments = fetch_pr_comments(repo_slug=repo_slug, pr_number=pr_number, github_token=github_token)
        if not comments and existing_comments is not None:
            comments = existing_comments
        comment_id = find_sticky_comment_id(comments, github_token)
        state_suffix = f"\n{encode_state_comment(state, github_token)}\n" if state is not None else ""
        if state_suffix and len(state_suffix) < 59_000:
            trunc_note = "\n\n… *(report truncated)*\n"
            limit = 60_000 - len(state_suffix)
            final_body = (body[: limit - len(trunc_note)] + trunc_note if len(body) > limit else body) + state_suffix
        else:
            trunc_note = "\n\n… *(report truncated)*\n"
            final_body = body[: 60_000 - len(trunc_note)] + trunc_note if len(body) > 60_000 else body
        payload = json.dumps({"body": final_body}).encode("utf-8")
        url, method = (f"https://api.github.com/repos/{repo_slug}/issues/comments/{comment_id}", "PATCH") if comment_id is not None else (base_url, "POST")
        with urllib.request.urlopen(urllib.request.Request(url, data=payload, headers=headers, method=method), timeout=15) as resp:
            resp.read()
        return True
    except (OSError, urllib.error.URLError, json.JSONDecodeError, ValueError) as exc:
        sys.stderr.write(f"[ci-review] WARNING: failed to post PR comment: {exc}\n")
        return False


def maybe_post_comment(
    repo_slug: str, pr_number: int, body: str,
    *, state: dict[str, Any] | None = None,
    existing_comments: list[dict[str, Any]] | None = None,
    expected_head_sha: str = "",
) -> bool:
    gh_token = os.environ.get("GITHUB_REVIEW_TOKEN", "").strip()
    if pr_number > 0 and gh_token:
        return upsert_github_pr_comment(
            repo_slug=repo_slug, pr_number=pr_number, body=body, github_token=gh_token,
            state=state, existing_comments=existing_comments, expected_head_sha=expected_head_sha,
        )
    return False


def extract_blocker_path(blocker: Any) -> str:
    """Return the repo-relative path from a serialized blocker dict, or '' if absent/PR-level."""
    if not isinstance(blocker, dict):
        return ""
    raw_path = blocker.get("path")
    bp = raw_path.strip() if isinstance(raw_path, str) else ""
    if not bp:
        bp = str(blocker.get("location") or "").split(":", 1)[0].strip()
    return "" if bp == "PR" else bp


def try_load_delta_review(
    *, repo_root: Path, base_sha: str, head_sha: str, rubric_sha: str,
    existing_comments: list[dict[str, Any]], github_token: str,
    policy: ReviewPolicy = DEFAULT_POLICY,
    full_tier: str = "",
) -> DeltaReview | None:
    if not existing_comments or not github_token:
        return None
    prior_state: dict[str, Any] | None = None
    for item in reversed(existing_comments):
        body = item.get("body")
        if not isinstance(body, str) or PR_COMMENT_MARKER not in body:
            continue
        if not _is_trusted_review_author(item):
            continue
        # Valid HMAC-v2 from a trusted author (or env-pinned GitHub App/bot) prevents NONE copy-paste replay.
        if (parsed := verify_and_parse_state(body, github_token)) is not None:
            prior_state = parsed
            break
    if prior_state is None or prior_state["rubric_sha"] != rubric_sha:
        return None
    prior_base, prior_head = prior_state["base_sha"], prior_state["head_sha"]
    if prior_head == head_sha or not HEX_SHA_RE.match(prior_head) or not HEX_SHA_RE.match(prior_base):
        return None
    prior_files = set(prior_state["files"])
    if prior_base != base_sha or run_git(repo_root, ["merge-base", "--is-ancestor", prior_head, head_sha])[0] != 0:
        return None
    try:
        delta_stats = collect_diff_stats(repo_root, prior_head, head_sha, policy, attr_source=base_sha)
    except RuntimeError:
        return None
    delta_churn = delta_stats.added_lines + delta_stats.deleted_lines
    cum_churn = prior_state["cumulative_churn"] + delta_churn
    if delta_churn > policy.delta_max_churn or cum_churn > policy.delta_max_churn or len(delta_stats.non_generated_files) > policy.delta_max_files:
        return None
    if full_tier and TIER_RANK.get(full_tier, 2) > TIER_RANK.get(prior_state["full_tier"], 0):
        return None
    all_delta = [*delta_stats.changed_files, *(delta_stats.rename_sources[p] for p in delta_stats.changed_files if p in delta_stats.rename_sources)]
    if any(is_redacted_path(p, policy) for p in all_delta):
        return None
    touched_delta = [*delta_stats.non_generated_files, *(delta_stats.rename_sources[p] for p in delta_stats.non_generated_files if p in delta_stats.rename_sources)]
    if any(is_high_risk_path(p, policy) and p not in prior_files for p in touched_delta):
        return None
    touched_set = set(touched_delta)
    for blocker in prior_state["blockers"]:
        bp = extract_blocker_path(blocker)
        if bp and is_high_risk_path(bp, policy) and bp not in touched_set:
            return None
    return DeltaReview(prior_head, prior_state["blockers"], delta_stats, cum_churn)


def extract_diff_hunk_lines(repo_root: Path, base_sha: str, head_sha: str, *, attr_source: str = "") -> dict[str, list[tuple[int, int]]]:
    attr_ref = attr_source or base_sha
    rc, out, _ = run_git(repo_root, ["-c", "core.quotepath=false", f"--attr-source={attr_ref}", "diff", "-M", "-U3", base_sha, head_sha], strip=False)
    if rc != 0 or not out:
        return {}
    hunks: dict[str, list[tuple[int, int]]] = {}
    cur_path: str | None = None
    in_header = False
    for line in out.split("\n"):
        if line.startswith("diff --git "):
            cur_path, in_header = None, True
        elif in_header and line.startswith("+++ "):
            m = _DIFF_FILE_RE.match(line)
            cur_path = m.group(1) if m else None
        elif line.startswith("@@ "):
            in_header = False
            if not cur_path:
                continue
            mh = _DIFF_HUNK_RE.match(line)
            if not mh:
                continue
            start = int(mh.group(1))
            count = int(mh.group(2)) if mh.group(2) is not None else 1
            if count > 0:
                hunks.setdefault(cur_path, []).append((start, start + count - 1))
    return hunks


def parse_finding_span(finding: dict[str, Any]) -> tuple[str, int, int] | None:
    path_raw = finding.get("path")
    start_raw = finding.get("start_line")
    if isinstance(path_raw, str) and path_raw.strip() and path_raw.strip() != "PR" and isinstance(start_raw, int) and not isinstance(start_raw, bool) and start_raw >= 1:
        end_raw = finding.get("end_line")
        end_line = end_raw if isinstance(end_raw, int) and not isinstance(end_raw, bool) and end_raw >= start_raw else start_raw
        return path_raw.strip(), start_raw, end_line
    loc = str(finding.get("location") or "").strip()
    m = _LOCATION_SPAN_RE.match(loc)
    if not m or m.group(1) == "PR":
        return None
    s = int(m.group(2))
    e = int(m.group(3)) if m.group(3) else s
    return (m.group(1).strip(), s, e) if s >= 1 and e >= s else None


def post_inline_pr_review(
    *, repo_root: Path, repo_slug: str, pr_number: int, base_sha: str, head_sha: str,
    findings: list[dict[str, Any]], github_token: str, attr_source: str = "",
) -> bool:
    if pr_number <= 0 or not github_token:
        return False
    actionable = [f for f in findings if f.get("severity") in {"Blocker", "Warning"}]
    if not actionable:
        return False
    hunks = extract_diff_hunk_lines(repo_root, base_sha, head_sha, attr_source=attr_source)
    if not hunks:
        return False
    comments: list[dict[str, Any]] = []
    for item in actionable:
        if len(comments) >= MAX_INLINE_COMMENTS:
            break
        span = parse_finding_span(item)
        if span is None:
            continue
        path, start_line, end_line = span
        file_hunks = hunks.get(path)
        if not file_hunks:
            continue
        end_hunk = next((h for h in file_hunks if h[0] <= end_line <= h[1]), None)
        body = f"**`[{item['severity']}]`** ({item.get('lens', '')}): {item.get('issue', '')}\n\n**Fix:** {item.get('fix', '')}"
        if end_hunk is not None:
            entry: dict[str, Any] = {"path": path, "line": end_line, "side": "RIGHT", "body": body}
            if start_line < end_line and end_hunk[0] <= start_line <= end_hunk[1]:
                entry["start_line"] = start_line
                entry["start_side"] = "RIGHT"
            comments.append(entry)
        elif any(h[0] <= start_line <= h[1] for h in file_hunks):
            comments.append({"path": path, "line": start_line, "side": "RIGHT", "body": body})
    if not comments:
        return False
    headers = _github_headers(github_token)
    reviews_url = f"https://api.github.com/repos/{repo_slug}/pulls/{pr_number}/reviews"
    try:
        next_url: str | None = f"{reviews_url}?per_page=100"
        for _ in range(MAX_COMMENT_PAGES):
            if not next_url:
                break
            with urllib.request.urlopen(urllib.request.Request(next_url, headers=headers), timeout=15) as resp:
                existing = json.loads(resp.read().decode("utf-8"))
                link_hdr = resp.headers.get("Link") or "" if hasattr(resp, "headers") else ""
            if isinstance(existing, list) and any(
                isinstance(r, dict)
                and r.get("commit_id") == head_sha
                and INLINE_REVIEW_MARKER in str(r.get("body") or "")
                and _is_trusted_review_author(r)
                for r in existing
            ):
                return False
            m = _NEXT_LINK_RE.search(link_hdr)
            next_url = m.group(1) if m else None
        payload = json.dumps({
            "commit_id": head_sha,
            "event": "COMMENT",
            "body": f"{INLINE_REVIEW_MARKER}\nInline annotations from `forup-pr-code-review` (see sticky summary comment for full verdict).",
            "comments": comments,
        }).encode("utf-8")
        with urllib.request.urlopen(urllib.request.Request(reviews_url, data=payload, headers=headers, method="POST"), timeout=15) as resp:
            resp.read()
        return True
    except (urllib.error.HTTPError, urllib.error.URLError, OSError, json.JSONDecodeError, ValueError) as exc:
        sys.stderr.write(f"[ci-review] WARNING: failed to post inline PR review (non-fatal): {exc}\n")
        return False
