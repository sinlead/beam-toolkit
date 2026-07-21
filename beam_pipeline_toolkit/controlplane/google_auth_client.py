"""Shared Application-Default-Credentials HTTP client helper.

Every backend service that needs to call a Google Cloud REST API directly
(rather than through a dedicated client library) gets its authenticated
session from here. Never uses a ``gcloud`` subprocess, never a browser
credential -- ADC only, resolved server-side.
"""
from __future__ import annotations


class CloudAccessError(RuntimeError):
    """Raised when ADC/credential setup itself fails for a cloud API call."""


def get_authorized_session():
    """Deferred import + ADC-only authenticated HTTP session."""
    import google.auth
    from google.auth.transport.requests import AuthorizedSession

    try:
        credentials, _ = google.auth.default()
    except Exception as exc:  # noqa: BLE001
        raise CloudAccessError("Application Default Credentials unavailable.") from exc
    return AuthorizedSession(credentials)
