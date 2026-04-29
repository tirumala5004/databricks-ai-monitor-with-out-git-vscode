"""Create/update Databricks secrets needed by the workflow monitor.

This script reads DATABRICKS_HOST and DATABRICKS_TOKEN from the local environment
or .env file. It does not print the token.
"""
from __future__ import annotations

import argparse
import os
import sys

import requests
from dotenv import load_dotenv


def api_post(host: str, token: str, path: str, payload: dict) -> requests.Response:
    response = requests.post(
        f"{host.rstrip('/')}{path}",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        json=payload,
        timeout=60,
    )
    return response


def main() -> int:
    parser = argparse.ArgumentParser(description="Create Databricks secret scope and token secret")
    parser.add_argument("--scope", default="databricks-monitor")
    parser.add_argument("--key", default="workspace-token")
    args = parser.parse_args()

    load_dotenv()
    host = os.getenv("DATABRICKS_HOST", "").rstrip("/")
    token = os.getenv("DATABRICKS_TOKEN", "")
    if not host or not token:
        print("DATABRICKS_HOST and DATABRICKS_TOKEN must be set in .env or environment", file=sys.stderr)
        return 1

    scope_response = api_post(
        host,
        token,
        "/api/2.0/secrets/scopes/create",
        {"scope": args.scope, "initial_manage_principal": "users"},
    )
    if scope_response.status_code == 400 and "RESOURCE_ALREADY_EXISTS" in scope_response.text:
        print(f"Secret scope already exists: {args.scope}")
    elif not scope_response.ok:
        print(f"Failed to create secret scope {args.scope}: {scope_response.status_code} {scope_response.text}", file=sys.stderr)
        return 1
    else:
        print(f"Created secret scope: {args.scope}")

    put_response = api_post(
        host,
        token,
        "/api/2.0/secrets/put",
        {"scope": args.scope, "key": args.key, "string_value": token},
    )
    if not put_response.ok:
        print(f"Failed to write secret {args.scope}/{args.key}: {put_response.status_code} {put_response.text}", file=sys.stderr)
        return 1

    print(f"Updated secret: {args.scope}/{args.key}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
