# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""airflow-provider-rjl: governed runs on the RJL Context Engine from Apache Airflow.

Built to work with Apache Airflow 2.10 and 3.1 (and so Amazon MWAA, Astronomer and Google Cloud Composer on those
lines). Nothing here can approve anything: the run API has no such route.
"""
__version__ = "0.1.0a1"


def get_provider_info():
    return {
        "package-name": "airflow-provider-rjl",
        "name": "RJL Context Engine",
        "description": "Governed runs of approved data product designs on the RJL Context Engine.",
        "versions": [__version__],
        "connection-types": [{"connection-type": "rjl", "hook-class-name": "rjl.airflow.hooks.rjl.RjlHook"}],
        "hooks": [{"integration-name": "RJL Context Engine", "python-modules": ["rjl.airflow.hooks.rjl"]}],
        "operators": [{"integration-name": "RJL Context Engine", "python-modules": ["rjl.airflow.operators.rjl"]}],
        "sensors": [{"integration-name": "RJL Context Engine", "python-modules": ["rjl.airflow.sensors.rjl"]}],
        "triggers": [{"integration-name": "RJL Context Engine", "python-modules": ["rjl.airflow.triggers.rjl"]}],
        "integrations": [{"integration-name": "RJL Context Engine",
                          "tags": ["service"]}],
    }
