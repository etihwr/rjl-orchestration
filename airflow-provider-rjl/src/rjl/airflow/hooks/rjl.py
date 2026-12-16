# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""RjlHook: the `rjl` connection type.

Connection fields:
  host       the engine address (https://engine.example.com); or extra.engine_url
  extra      {"auth": "iam" | "oidc-file" | "oidc-env" | "github" | "gcp" | "client-credentials",
              "region": ..., "token_file": ..., "token_env": ..., "audience": ...,
              "token_url": ..., "resource_server": ..., "product_page_url": "https://.../products/{product}"}
  login      the OAuth client id (client-credentials only)
  password   the OAuth client secret (client-credentials only), held by Airflow's secrets backend; read when a token
             is needed and never logged

On Amazon MWAA and Astronomer on AWS use auth "iam" (the environment's execution role); on Cloud Composer "gcp";
on Kubernetes "oidc-file" with a projected service account token.
"""
try:  # Airflow 3
    from airflow.sdk import BaseHook
except ImportError:  # Airflow 2
    from airflow.hooks.base import BaseHook

import rjl_runs as R


class RjlHook(BaseHook):
    conn_name_attr = "rjl_conn_id"
    default_conn_name = "rjl_default"
    conn_type = "rjl"
    hook_name = "RJL Context Engine"

    def __init__(self, rjl_conn_id=default_conn_name, **kw):
        super().__init__()
        self.rjl_conn_id = rjl_conn_id
        self._client = None
        self._kw = kw

    @classmethod
    def get_ui_field_behaviour(cls):
        return {"hidden_fields": ["schema", "port"],
                "relabeling": {"host": "Engine address (https)", "login": "OAuth client id (client credentials only)",
                               "password": "OAuth client secret (client credentials only)"},
                "placeholders": {"extra": '{"auth": "iam"}'}}

    def _conn(self):
        return self.get_connection(self.rjl_conn_id)

    @staticmethod
    def _extra(conn):
        ex = conn.extra_dejson if hasattr(conn, "extra_dejson") else {}
        return dict(ex or {})

    def engine_url(self, conn=None):
        conn = conn or self._conn()
        ex = self._extra(conn)
        url = ex.get("engine_url") or conn.host or ""
        if url and "://" not in url:
            url = "https://" + url
        if conn.port and url.count(":") < 2:
            url = f"{url}:{conn.port}"
        return url

    def auth(self, conn=None):
        conn = conn or self._conn()
        ex = self._extra(conn)
        kind = ex.get("auth", "iam")
        if kind == "iam":
            return R.IamAuth(ex.get("region"))
        if kind == "oidc-file":
            return R.OidcAuth.from_file(ex["token_file"])
        if kind == "oidc-env":
            return R.OidcAuth.from_env(ex["token_env"])
        if kind == "github":
            return R.OidcAuth.github_actions(ex["audience"])
        if kind == "gcp":
            return R.OidcAuth.google_metadata(ex["audience"])
        if kind == "client-credentials":
            conn_id = self.rjl_conn_id
            return R.ClientCredentialsAuth(ex["token_url"], conn.login,
                                           lambda: type(self).get_connection(conn_id).password,
                                           resource_server=ex.get("resource_server"))
        if kind == "none":
            return R.NoAuth()
        raise ValueError(f"unknown auth {kind!r} on connection {self.rjl_conn_id}")

    def get_conn(self):
        if self._client is None:
            conn = self._conn()
            self._client = R.Client(self.engine_url(conn), self.auth(conn), **self._kw)
        return self._client

    def product_page(self, product):
        try:
            conn = self._conn()
            tmpl = self._extra(conn).get("product_page_url") or (self.engine_url(conn) + "/#/products/{product}")
            return tmpl.format(product=product)
        except Exception:  # noqa: BLE001  a link is a convenience
            return None

    def test_connection(self):
        try:
            self.get_conn().list(limit=1)
            return True, "Signed in; the run API answered."
        except R.RjlError as e:
            return False, f"{e.code}: {e.problem.get('title')}"
        except Exception as e:  # noqa: BLE001
            return False, type(e).__name__
