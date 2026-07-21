"""Recursive forbidden-key scanner: a reusable PII/secret-leak guardrail.

If any of the configured substrings show up as part of a dict key
anywhere in an object graph, the object is rejected outright rather than
silently sanitized -- silent stripping could hide a real integration
mistake. This is meant to guard *sanctioned outputs* (aggregate metric
rows, telemetry events, run manifests -- anything about to be persisted
or transmitted), not the raw records flowing internally through a
pipeline, which legitimately need to carry things like a customer id.

Ship with a sensible generic default list; extend it (never narrow the
mechanism) for your own domain via ``forbidden_substrings``/
``allowed_key_exceptions`` on your own :class:`LeakGuard` instance.
"""
from __future__ import annotations

from typing import Any, Iterable

#: Case-insensitive substrings matched against every dict key found
#: anywhere in a nested object graph (dict / list / tuple).
DEFAULT_FORBIDDEN_KEY_SUBSTRINGS: "tuple[str, ...]" = (
    "customer_id",
    "email",
    "name",
    "phone",
    "address",
    "payload",
    "raw",
    "token",
    "secret",
    "credential",
    "service_account",
    "traceback",
    "stack",
    "log",
)


class SafetyViolation(ValueError):
    """Raised when a forbidden key is found anywhere in an object graph."""

    def __init__(self, key_path: str, matched_substring: str):
        """Record the offending key path and the substring it matched."""
        self.key_path = key_path
        self.matched_substring = matched_substring
        super().__init__(
            f"Forbidden key '{key_path}' matched banned substring '{matched_substring}'. "
            "This key must be removed, not renamed or allow-listed away."
        )


class LeakGuard:
    """A configured forbidden-key scanner.

    Construct one per app/domain with your own substring list and
    allow-list exceptions, then reuse its ``assert_safe``/``is_safe``
    methods everywhere -- event generation, pipeline validation, API
    response models, telemetry construction, anything about to be
    persisted or transmitted.
    """

    def __init__(
        self,
        *,
        forbidden_substrings: Iterable[str] = DEFAULT_FORBIDDEN_KEY_SUBSTRINGS,
        allowed_key_exceptions: Iterable[str] = (),
    ) -> None:
        """Configure the guard with a forbidden-substring list and key allow-list."""
        self.forbidden_substrings = tuple(forbidden_substrings)
        self.allowed_key_exceptions = frozenset(allowed_key_exceptions)

    def _check_key(self, key: str, path: str) -> None:
        """Raise ``SafetyViolation`` if ``key`` matches a forbidden substring and isn't allow-listed."""
        if key in self.allowed_key_exceptions:
            return
        lowered = key.lower()
        for banned in self.forbidden_substrings:
            if banned in lowered:
                raise SafetyViolation(path, banned)

    def assert_safe(self, obj: Any, _path: str = "$") -> None:
        """Recursively assert that ``obj`` contains no forbidden keys."""
        if isinstance(obj, dict):
            for key, value in obj.items():
                key_str = str(key)
                self._check_key(key_str, f"{_path}.{key_str}")
                self.assert_safe(value, f"{_path}.{key_str}")
        elif isinstance(obj, (list, tuple)):
            for index, item in enumerate(obj):
                self.assert_safe(item, f"{_path}[{index}]")
        # Scalars (str/int/float/bool/None/Decimal/etc.) carry no keys.

    def is_safe(self, obj: Any) -> bool:
        """Non-raising convenience wrapper around ``assert_safe``."""
        try:
            self.assert_safe(obj)
        except SafetyViolation:
            return False
        return True


#: A ready-to-use default guard with no app-specific exceptions. This
#: package's own modules use this instance via the module-level
#: ``assert_safe``/``is_safe`` below. An app with its own legitimate field
#: names (e.g. ``job_name``, ``namespace``) should construct its own
#: ``LeakGuard`` with ``allowed_key_exceptions`` instead of relying on
#: this one.
default_guard = LeakGuard()
assert_safe = default_guard.assert_safe
is_safe = default_guard.is_safe
