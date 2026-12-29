"""Vertex AI authentication, SSE stream assembly, and deadline-aware retry client."""

from __future__ import annotations

import http.client
import json
import os
import random
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any

API_TIMEOUT_SECONDS = 240
MAX_API_RETRIES = 5
RETRYABLE_HTTP_STATUS = frozenset({429, 500, 502, 503, 504})
METADATA_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
)


class RetryableSSEError(RuntimeError):
    """Raised when an SSE stream emits a retryable Vertex AI error code."""


def get_access_token() -> str:
    env_token = os.environ.get("FORUP_REVIEW_ACCESS_TOKEN", "").strip()
    if env_token:
        return env_token
    req = urllib.request.Request(METADATA_TOKEN_URL, headers={"Metadata-Flavor": "Google"}, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=1) as resp:
            token = json.loads(resp.read().decode("utf-8")).get("access_token")
            if isinstance(token, str) and token.strip():
                return token.strip()
    except (OSError, urllib.error.URLError, json.JSONDecodeError, ValueError):
        pass
    try:
        proc = subprocess.run(
            ["gcloud", "auth", "print-access-token", "--quiet"],
            capture_output=True, text=True, timeout=15, check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        pass
    raise RuntimeError("Unable to obtain GCP access token from metadata server or gcloud.")


def vertex_endpoint(project: str, location: str, model: str) -> str:
    host = "aiplatform.googleapis.com" if location == "global" else f"{location}-aiplatform.googleapis.com"
    return (
        f"https://{host}/v1/projects/{project}/locations/{location}"
        f"/publishers/google/models/{model}:streamGenerateContent?alt=sse"
    )


def parse_sse_response(raw_stream: Any, *, deadline: float | None = None) -> dict[str, Any]:
    merged_parts: list[dict[str, Any]] = []
    finish_reason: Any = None
    usage_metadata: dict[str, Any] | None = None
    prompt_feedback: Any = None
    is_sse: bool | None = None
    raw_lines: list[bytes] = []
    saw_chunk = False

    for raw_line in raw_stream:
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("Wall-clock deadline reached while reading Vertex AI SSE stream.")
        line_bytes = raw_line if isinstance(raw_line, bytes) else bytes(raw_line) if isinstance(raw_line, bytearray) else str(raw_line).encode("utf-8")
        stripped = line_bytes.strip()
        if not stripped:
            continue
        if is_sse is None:
            is_sse = stripped.startswith((b"data:", b"event:", b":"))
        if not is_sse:
            raw_lines.append(line_bytes)
            continue
        if not stripped.startswith(b"data:"):
            continue
        data_bytes = stripped[5:].strip()
        if not data_bytes or data_bytes == b"[DONE]":
            continue
        chunk = json.loads(data_bytes.decode("utf-8"))
        if not isinstance(chunk, dict):
            raise TypeError("Vertex AI SSE chunk must be a JSON object.")
        if chunk.get("error"):
            err_obj = chunk["error"]
            err_code = err_obj.get("code") if isinstance(err_obj, dict) else None
            msg = f"Vertex AI SSE error: {err_obj!r}"
            if isinstance(err_code, int) and err_code in RETRYABLE_HTTP_STATUS:
                raise RetryableSSEError(msg)
            raise RuntimeError(msg)
        saw_chunk = True
        if chunk.get("promptFeedback") is not None:
            prompt_feedback = chunk["promptFeedback"]
        if isinstance(chunk.get("usageMetadata"), dict):
            usage_metadata = chunk["usageMetadata"]
        candidates = chunk.get("candidates")
        if not isinstance(candidates, list) or not candidates:
            continue
        first = candidates[0]
        if not isinstance(first, dict):
            raise TypeError("Vertex AI candidate must be an object.")
        if first.get("finishReason"):
            finish_reason = first["finishReason"]
        content = first.get("content")
        parts = content.get("parts") if isinstance(content, dict) else None
        if not isinstance(parts, list):
            continue
        for part in parts:
            if not isinstance(part, dict):
                continue
            keys = set(part.keys())
            if keys == {"text"} and isinstance(part["text"], str):
                if not part["text"]:
                    continue
                if merged_parts and set(merged_parts[-1].keys()) == {"text"} and isinstance(merged_parts[-1]["text"], str):
                    merged_parts[-1]["text"] += part["text"]
                else:
                    merged_parts.append({"text": part["text"]})
            elif keys == {"text", "thought"} and isinstance(part["text"], str) and isinstance(part["thought"], bool):
                if not part["text"]:
                    continue
                if (
                    merged_parts
                    and set(merged_parts[-1].keys()) == {"text", "thought"}
                    and isinstance(merged_parts[-1]["text"], str)
                    and merged_parts[-1]["thought"] == part["thought"]
                ):
                    merged_parts[-1]["text"] += part["text"]
                else:
                    merged_parts.append({"text": part["text"], "thought": part["thought"]})
            else:
                merged_parts.append(part)

    if is_sse is False:
        return json.loads(b"".join(raw_lines).decode("utf-8"))
    if not saw_chunk:
        raise http.client.IncompleteRead(b"")
    if not merged_parts and finish_reason is None and prompt_feedback is not None:
        return {"candidates": [], "promptFeedback": prompt_feedback}
    if finish_reason is None:
        raise http.client.IncompleteRead(b"")
    candidate: dict[str, Any] = {"finishReason": finish_reason}
    if merged_parts:
        candidate["content"] = {"role": "model", "parts": merged_parts}
    result: dict[str, Any] = {"candidates": [candidate]}
    if usage_metadata is not None:
        result["usageMetadata"] = usage_metadata
    if prompt_feedback is not None:
        result["promptFeedback"] = prompt_feedback
    return result


def retry_sleep_seconds(attempt: int, retry_after: str | None) -> float:
    if retry_after:
        try:
            return min(max(float(retry_after.strip()), 1.0), 30.0)
        except ValueError:
            pass
    return min(2.0**attempt, 24.0) + random.uniform(0.0, 1.5)


def call_vertex_ai(
    *, endpoint: str, token: str, payload: dict[str, Any],
    quota_project: str = "", allow_token_refresh: bool = False,
    deadline: float | None = None,
) -> tuple[dict[str, Any], str]:
    current_token, refreshed, attempt = token, False, 1
    body_bytes = json.dumps(payload).encode("utf-8")

    def _rem() -> float | None:
        return None if deadline is None else deadline - time.monotonic()

    while True:
        rem = _rem()
        if rem is not None and rem <= 1.0:
            raise TimeoutError("Wall-clock deadline reached before Vertex AI request.")
        req_timeout = API_TIMEOUT_SECONDS if rem is None else max(1, min(API_TIMEOUT_SECONDS, int(rem)))
        headers = {"Authorization": f"Bearer {current_token}", "Content-Type": "application/json"}
        if quota_project:
            headers["x-goog-user-project"] = quota_project
        req = urllib.request.Request(endpoint, data=body_bytes, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=req_timeout) as resp:
                return parse_sse_response(resp, deadline=deadline), current_token
        except urllib.error.HTTPError as exc:
            err_detail = exc.read().decode("utf-8", errors="replace")[:500]
            if exc.code == 401 and allow_token_refresh and not refreshed:
                refreshed = True
                current_token = get_access_token()
                sys.stderr.write("[ci-review] refreshed access token after HTTP 401\n")
                continue
            rem = _rem()
            if exc.code in RETRYABLE_HTTP_STATUS and attempt < MAX_API_RETRIES:
                delay = retry_sleep_seconds(attempt, exc.headers.get("Retry-After"))
                if rem is not None and delay >= rem - 2.0:
                    raise RuntimeError(f"Vertex AI HTTP {exc.code} (no budget to retry): {err_detail}") from exc
                sys.stderr.write(f"[ci-review] retryable HTTP {exc.code} (attempt {attempt}), sleeping {delay:.1f}s\n")
                attempt += 1
                time.sleep(delay)
                continue
            raise RuntimeError(f"Vertex AI HTTP {exc.code}: {err_detail}") from exc
        except (urllib.error.URLError, http.client.HTTPException, RetryableSSEError, TimeoutError, OSError, json.JSONDecodeError, ValueError) as exc:
            rem = _rem()
            if attempt < MAX_API_RETRIES:
                delay = retry_sleep_seconds(attempt, None)
                if rem is not None and delay >= rem - 2.0:
                    raise RuntimeError(f"Vertex AI request failed (no budget to retry): {exc}") from exc
                sys.stderr.write(f"[ci-review] transient API error (attempt {attempt}): {exc}, sleeping {delay:.1f}s\n")
                attempt += 1
                time.sleep(delay)
                continue
            raise RuntimeError(f"Vertex AI request failed: {exc}") from exc
