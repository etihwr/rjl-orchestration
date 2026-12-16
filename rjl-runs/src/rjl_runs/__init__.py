# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""rjl-runs: a client for the RJL Context Engine run API v1 (governed runs of approved data product designs).

The engine decides whether a run may start (approved design, an approved run grant, windows, limits and kill
switches) and reconciles every run itself; this client only asks, waits and reports. Built to work with run API v1.
"""
__version__ = "0.1.0a1"
API_VERSION = "v1"

from .auth import ClientCredentialsAuth, IamAuth, NoAuth, OidcAuth  # noqa: E402
from .client import TERMINAL, Client, idempotency_key, outcome  # noqa: E402
from .errors import (ApprovalPending, DataCheckFailed, GovernanceRefusal, Retryable, RjlError,  # noqa: E402
                     UsageError, error_for, exit_code_for)

__all__ = ["Client", "IamAuth", "OidcAuth", "ClientCredentialsAuth", "NoAuth", "idempotency_key", "outcome", "TERMINAL",
           "RjlError", "GovernanceRefusal", "ApprovalPending", "DataCheckFailed", "Retryable", "UsageError",
           "error_for", "exit_code_for", "__version__", "API_VERSION"]
