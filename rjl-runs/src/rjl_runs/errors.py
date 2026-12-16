# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""Typed exceptions for the run API's problem catalog (problems.json, a copy of the engine's
schemas/rjl.run-problems.v1.json; a test keeps the two equal).

  GovernanceRefusal  a control refused the run; do not rerun          CLI exit 10
  ApprovalPending    a person must approve first (or the wait timed out)  CLI exit 11
  DataCheckFailed    the run ended failed or held on the engine's checks  CLI exit 20
  Retryable          try again later                                    CLI exit 30
  UsageError         the request or the sign-in is wrong                CLI exit 40
"""
import json
from importlib import resources

_CATALOG = None


def catalog():
    global _CATALOG
    if _CATALOG is None:
        _CATALOG = json.loads(resources.files("rjl_runs").joinpath("problems.json").read_text())
    return _CATALOG


class RjlError(Exception):
    """A refusal or failure with a catalog code. `problem` is the RFC 9457 body (no data values, no secrets)."""
    kind = "usage"
    exit_code = 40

    def __init__(self, code, problem=None, run=None):
        self.code, self.problem, self.run = code, dict(problem or {}), run
        title = self.problem.get("title") or code
        detail = self.problem.get("detail") or ""
        super().__init__(f"{code}: {title}" + (f" ({detail})" if detail and detail != title + "." else ""))

    @property
    def retryable(self):
        return self.kind == "retryable"

    @property
    def run_id(self):
        return self.problem.get("run_id") or (self.run or {}).get("run_id")

    @property
    def audit_id(self):
        return self.problem.get("audit_id")


class GovernanceRefusal(RjlError):
    kind, exit_code = "governance", 10


class ApprovalPending(RjlError):
    kind, exit_code = "approval", 11

    @property
    def approval_id(self):
        return self.problem.get("approval_id")


class DataCheckFailed(RjlError):
    kind, exit_code = "data_check", 20


class Retryable(RjlError):
    kind, exit_code = "retryable", 30


class UsageError(RjlError):
    kind, exit_code = "usage", 40


BY_KIND = {"governance": GovernanceRefusal, "approval": ApprovalPending, "data_check": DataCheckFailed,
           "retryable": Retryable, "usage": UsageError}


def kind_of(code):
    c = catalog()["codes"].get(code)
    return c["kind"] if c else "usage"


def error_for(code, problem=None, run=None):
    """The typed exception for a catalog code (an unknown code is a usage error, never retried)."""
    return BY_KIND[kind_of(code)](code, problem, run)


def exit_code_for(code):
    c = catalog()["codes"].get(code)
    return c["exit_code"] if c else 40
