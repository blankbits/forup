"""Hard single-use 2025 out-of-sample lockbox guard.

Research, development, testing, and cross-validation are restricted to `<= 2024-12-31`.
Any attempt to read, list, or evaluate dates `>= 2025-01-01` raises `LockboxViolationError`
unless an explicit `LockboxAuthorization` is issued with both:
1. A non-empty justification `reason`.
2. Environment variable `FORUP_ALLOW_OOS_LOCKBOX_2025=I_UNDERSTAND_SINGLE_USE`.
"""

from __future__ import annotations

import datetime as dt
import getpass
import os
import secrets
from collections.abc import Sequence
from dataclasses import dataclass

DEFAULT_RESEARCH_END_DATE = dt.date(2024, 12, 31)
LOCKBOX_START_DATE = dt.date(2025, 1, 1)
LOCKBOX_ENV_VAR = "FORUP_ALLOW_OOS_LOCKBOX_2025"
LOCKBOX_ENV_ACK = "I_UNDERSTAND_SINGLE_USE"

_ISSUED_TOKENS: set[str] = set()


class LockboxViolationError(RuntimeError):
    """Raised when code attempts to access 2025 OOS lockbox data without authorization."""


@dataclass(frozen=True)
class LockboxAuthorization:
    """Explicit, audited authorization to touch dates >= 2025-01-01."""

    reason: str
    authorized_by: str
    allow_reuse: bool
    issued_at_utc: str
    _token: str

    @classmethod
    def authorize(
        cls,
        reason: str,
        *,
        allow_reuse: bool = False,
        authorized_by: str | None = None,
    ) -> LockboxAuthorization:
        """Issue a validated authorization token after verifying env guard and reason."""
        clean_reason = reason.strip()
        if not clean_reason:
            raise LockboxViolationError(
                "2025 OOS lockbox unlock requires a non-empty justification reason."
            )
        env_val = os.getenv(LOCKBOX_ENV_VAR, "").strip()
        if env_val != LOCKBOX_ENV_ACK:
            raise LockboxViolationError(
                f"2025 OOS lockbox is sealed. Set {LOCKBOX_ENV_VAR}={LOCKBOX_ENV_ACK} "
                "explicitly for a single-use audited holdout evaluation."
            )
        actor = (authorized_by or os.getenv("USER") or getpass.getuser() or "unknown").strip()
        token = secrets.token_hex(16)
        _ISSUED_TOKENS.add(token)
        return cls(
            reason=clean_reason,
            authorized_by=actor,
            allow_reuse=bool(allow_reuse),
            issued_at_utc=dt.datetime.now(dt.UTC).isoformat(),
            _token=token,
        )

    def is_valid(self) -> bool:
        return self._token in _ISSUED_TOKENS


def assert_dates_allowed(
    dates: Sequence[dt.date],
    authorization: LockboxAuthorization | None = None,
    *,
    research_max_date: dt.date = DEFAULT_RESEARCH_END_DATE,
) -> bool:
    """Validate that `dates` do not breach the 2025 lockbox ceiling.

    Returns `True` if at least one date is in the 2025+ lockbox region (and properly
    authorized), or `False` if all dates are within the research ceiling.
    """
    ceiling = min(research_max_date, DEFAULT_RESEARCH_END_DATE)
    offending = sorted({d for d in dates if d > ceiling})
    if not offending:
        return False

    sample = ", ".join(d.isoformat() for d in offending[:5])
    if len(offending) > 5:
        sample += f", ... ({len(offending)} total)"

    if authorization is None or not authorization.is_valid():
        raise LockboxViolationError(
            f"Access to OOS lockbox date(s) [{sample}] (ceiling {ceiling.isoformat()}) "
            "is blocked. Supply a valid LockboxAuthorization via "
            f"LockboxAuthorization.authorize(...) with {LOCKBOX_ENV_VAR}={LOCKBOX_ENV_ACK}."
        )
    return True
