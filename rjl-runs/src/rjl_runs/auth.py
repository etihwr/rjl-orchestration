# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""Sign-in for the run API, in order of preference (no static key exists):

  IamAuth                 AWS Signature Version 4 with the caller's own role (Amazon MWAA execution role, a Step
                          Functions or Lambda role, an EC2 or Databricks instance profile). Needs botocore.
  OidcAuth                a workload identity token from the orchestrator's own issuer: a token file
                          (Kubernetes, AWS_WEB_IDENTITY_TOKEN_FILE), an environment variable, GitHub Actions'
                          token request, or the Google metadata server (Cloud Composer, Cloud Workflows).
  ClientCredentialsAuth   OAuth 2.0 client credentials for schedulers that cannot federate (Control-M, Autosys,
                          Airflow on premises): the secret is read from the client's own vault through a callable at
                          the moment a token is needed, kept only in memory and never logged; tokens are cached until
                          a minute before they expire (the engine accepts at most 60 minutes).

Nothing here writes a token or a secret to disk, a log or an exception message.
"""
import base64
import json
import os
import time
import urllib.parse
import urllib.request


class Auth:
    prefix = "/v1/"

    def headers(self, method, url, body):
        raise NotImplementedError

    def __repr__(self):  # never show a token or secret
        return f"<{type(self).__name__}>"


class IamAuth(Auth):
    """SigV4 for API Gateway (service execute-api) on the /v1/iam/ paths."""
    prefix = "/v1/iam/"

    def __init__(self, region=None, session=None):
        self.region = region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
        self.session = session

    def headers(self, method, url, body):
        try:
            from botocore.auth import SigV4Auth
            from botocore.awsrequest import AWSRequest
            from botocore.session import Session
        except ImportError:
            raise RuntimeError("IAM sign-in needs botocore (pip install rjl-runs[aws])") from None
        creds = (self.session or Session()).get_credentials()
        if creds is None:
            raise RuntimeError("no AWS credentials for IAM sign-in (an execution role or instance profile)")
        req = AWSRequest(method=method, url=url, data=body or b"", headers={"content-type": "application/json"})
        SigV4Auth(creds.get_frozen_credentials() if hasattr(creds, "get_frozen_credentials") else creds,
                  "execute-api", self.region).add_auth(req)
        return dict(req.headers.items())


class OidcAuth(Auth):
    """A bearer workload identity token from a provider callable, read fresh for every request (tokens are short)."""

    def __init__(self, provider):
        self.provider = provider

    @classmethod
    def from_file(cls, path):
        from pathlib import Path
        return cls(lambda: Path(path).read_text(encoding="utf-8").strip())

    @classmethod
    def from_env(cls, name):
        def read():
            v = os.environ.get(name)
            if not v:
                raise RuntimeError(f"environment variable {name} holds no token")
            return v.strip()
        return cls(read)

    @classmethod
    def github_actions(cls, audience):
        """GitHub Actions' OIDC token (the job needs permissions: id-token: write)."""
        def read():
            url, tok = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL"), os.environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
            if not url or not tok:
                raise RuntimeError("not running in GitHub Actions with id-token: write")
            req = urllib.request.Request(url + "&audience=" + urllib.parse.quote(audience),
                                         headers={"authorization": "Bearer " + tok})
            with urllib.request.urlopen(req, timeout=10) as r:  # noqa: S310  GitHub's own token service
                return json.loads(r.read())["value"]
        return cls(read)

    @classmethod
    def google_metadata(cls, audience):
        """A Google service account ID token from the metadata server (Cloud Composer, Cloud Run, GCE)."""
        def read():
            url = ("http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"
                   "?format=full&audience=" + urllib.parse.quote(audience))
            req = urllib.request.Request(url, headers={"Metadata-Flavor": "Google"})
            with urllib.request.urlopen(req, timeout=5) as r:  # noqa: S310  the instance's own metadata server
                return r.read().decode().strip()
        return cls(read)

    def headers(self, method, url, body):
        return {"authorization": "Bearer " + self.provider()}


class ClientCredentialsAuth(Auth):
    """OAuth 2.0 client credentials. `secret` is a callable that reads the client secret from the client's vault."""

    def __init__(self, token_url, client_id, secret, scopes=("runs.start", "runs.read"), resource_server=None,
                 opener=None, clock=time.time):
        if not str(token_url).startswith("https://"):
            raise ValueError("the token URL must be https")
        if not callable(secret):
            raise TypeError("secret must be a callable that reads the secret from your vault, never a string")
        self.token_url, self.client_id, self.secret = token_url, client_id, secret
        self.scopes = [f"{resource_server}/{s}" if resource_server else s for s in scopes]
        self.opener, self.clock = opener or urllib.request.urlopen, clock
        self._tok, self._until = None, 0

    def token(self):
        if self._tok and self.clock() < self._until:
            return self._tok
        basic = base64.b64encode(f"{self.client_id}:{self.secret()}".encode()).decode()
        data = urllib.parse.urlencode({"grant_type": "client_credentials", "scope": " ".join(self.scopes)}).encode()
        req = urllib.request.Request(self.token_url, data=data, headers={
            "authorization": "Basic " + basic, "content-type": "application/x-www-form-urlencoded"})
        try:
            with self.opener(req, timeout=10) as r:
                doc = json.loads(r.read())
        except Exception as e:  # noqa: BLE001  never echo the request (it carries the secret)
            raise RuntimeError(f"the token endpoint refused the client ({type(e).__name__})") from None
        life = int(doc.get("expires_in") or 300)
        self._tok, self._until = doc["access_token"], self.clock() + max(0, min(life, 3600) - 60)
        return self._tok

    def headers(self, method, url, body):
        return {"authorization": "Bearer " + self.token()}


class NoAuth(Auth):
    """Only for a local engine on 127.0.0.1 in tests; refused for any other host by the client."""

    def headers(self, method, url, body):
        return {}
