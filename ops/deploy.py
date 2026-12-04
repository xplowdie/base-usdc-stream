"""Deliver the committed code to the EC2 instance and run it there, without SSH.

Laptop side (`deploy`, `ssm`): `git archive HEAD` → S3 → `aws ssm send-command`. The command
carries only the bucket, the commit, the mode and the region; the instance reads its secrets
itself (ops/remote_deploy.sh), so the laptop, the SSM history and the logs never hold one.

Instance side (`render-env`, inside the image): the .env from the environment, keys in a fixed
order, a blank HyperSync token refused for `run`, values limited to characters that cannot
break the file; `describe` is the same with every secret masked, for the logs.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time

ENV_KEYS = (
    "CLICKHOUSE_PASSWORD", "CLICKHOUSE_GRAFANA_PASSWORD", "HYPERSYNC_TOKEN", "MAX_MBPS",
    "QUIET_WINDOW",
)
SECRET_KEYS = frozenset({"CLICKHOUSE_PASSWORD", "CLICKHOUSE_GRAFANA_PASSWORD", "HYPERSYNC_TOKEN"})
DEFAULTS = {"MAX_MBPS": "0"}
MODES = ("demo", "run")

_SAFE_VALUE = re.compile(r"[A-Za-z0-9._:/@+=-]*")
_SHA = re.compile(r"[0-9a-f]{40}")
_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_REGION = re.compile(r"[a-z]{2}(-[a-z]+)+-\d")
TF_MAIN = "infra/aws/main"


def _values(params: dict[str, str]) -> dict[str, str]:
    mode = params.get("mode")
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, not {mode!r}")
    values = {k: params.get(k) or DEFAULTS.get(k, "") for k in ENV_KEYS}
    for key, value in values.items():
        if not _SAFE_VALUE.fullmatch(value):
            raise ValueError(f"{key} has characters that could break the .env file")
    if not values["CLICKHOUSE_PASSWORD"]:
        raise ValueError("CLICKHOUSE_PASSWORD is empty")
    if not values["CLICKHOUSE_GRAFANA_PASSWORD"]:
        raise ValueError("CLICKHOUSE_GRAFANA_PASSWORD is empty")
    if values["CLICKHOUSE_GRAFANA_PASSWORD"] == values["CLICKHOUSE_PASSWORD"]:
        raise ValueError("CLICKHOUSE_GRAFANA_PASSWORD must differ from CLICKHOUSE_PASSWORD")
    if mode == "run" and not values["HYPERSYNC_TOKEN"]:
        raise ValueError("HYPERSYNC_TOKEN is empty; `run` needs it (put it in SSM first)")
    return values


def render_env(params: dict[str, str]) -> str:
    return "".join(f"{k}={v}\n" for k, v in _values(params).items())


def describe(params: dict[str, str]) -> str:
    def shown(key: str, value: str) -> str:
        if key in SECRET_KEYS:
            return "***" if value else "(empty)"
        return value

    return "".join(f"{k}={shown(k, v)}\n" for k, v in _values(params).items())


def remote_commands(bucket: str, sha: str, mode: str, region: str) -> list[str]:
    """The shell lines SSM runs on the instance; every value is checked, none is a secret."""
    checks = ((_BUCKET, bucket, "bucket"), (_SHA, sha, "commit"), (_REGION, region, "region"))
    for pattern, value, name in checks:
        if not pattern.fullmatch(value):
            raise ValueError(f"unexpected {name}: {value!r}")
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, not {mode!r}")
    return [
        "set -eu",
        f"export AWS_REGION={region}",
        "mkdir -p /opt/usdc && cd /opt/usdc",
        f"aws s3 cp --only-show-errors s3://{bucket}/release-{sha}.tar.gz release.tar.gz",
        f"rm -rf app-{sha} && mkdir app-{sha} && tar -xzf release.tar.gz -C app-{sha}",
        f"ln -sfn app-{sha} app",
        f"bash app/ops/remote_deploy.sh {mode}",
    ]


def send_deploy(ssm, instance_id: str, bucket: str, sha: str, mode: str, region: str) -> str:
    response = ssm.send_command(
        InstanceIds=[instance_id],
        DocumentName="AWS-RunShellScript",
        Comment=f"deploy {sha[:7]} {mode}",
        Parameters={"commands": remote_commands(bucket, sha, mode, region),
                    "executionTimeout": ["1800"]},
    )
    return response["Command"]["CommandId"]


# --- laptop side ---------------------------------------------------------------------------------

def _git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def _outputs() -> dict[str, str]:
    out = subprocess.run(["terraform", f"-chdir={TF_MAIN}", "output", "-json"],
                         check=True, capture_output=True, text=True).stdout
    return {k: v["value"] for k, v in json.loads(out).items()}


def _wait_online(ssm, instance_id: str, timeout_s: float = 600) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        info = ssm.describe_instance_information(
            Filters=[{"Key": "InstanceIds", "Values": [instance_id]}]
        )["InstanceInformationList"]
        if info and info[0]["PingStatus"] == "Online":
            return
        time.sleep(10)
    raise TimeoutError(f"{instance_id} not Online in SSM after {timeout_s} s")


def _wait_and_print(ssm, command_id: str, instance_id: str) -> int:
    while True:
        time.sleep(5)
        try:
            inv = ssm.get_command_invocation(CommandId=command_id, InstanceId=instance_id)
        except ssm.exceptions.InvocationDoesNotExist:
            continue
        if inv["Status"] in ("Pending", "InProgress", "Delayed"):
            continue
        print(inv["StandardOutputContent"], end="")
        print(inv["StandardErrorContent"], end="", file=sys.stderr)
        print(f"\nssm: {inv['Status']}", file=sys.stderr)
        return 0 if inv["Status"] == "Success" else 1


def deploy(session, mode: str) -> int:
    if _git("status", "--porcelain", "--untracked-files=no").strip():
        raise SystemExit("uncommitted changes: the deploy ships HEAD, so commit first")
    sha = _git("rev-parse", "HEAD").strip()
    out = _outputs()
    archive = subprocess.run(["git", "archive", "--format=tar.gz", sha],
                             check=True, capture_output=True).stdout
    session.client("s3").put_object(Bucket=out["artifacts_bucket"],
                                    Key=f"release-{sha}.tar.gz", Body=archive)
    ssm = session.client("ssm")
    _wait_online(ssm, out["instance_id"])
    command_id = send_deploy(ssm, out["instance_id"], out["artifacts_bucket"], sha, mode,
                             out["region"])
    print(f"deploy {sha[:7]} ({mode}): ssm command {command_id}", file=sys.stderr)
    return _wait_and_print(ssm, command_id, out["instance_id"])


def run_remote(session, command: str) -> int:
    out = _outputs()
    ssm = session.client("ssm")
    response = ssm.send_command(
        InstanceIds=[out["instance_id"]],
        DocumentName="AWS-RunShellScript",
        Comment="make aws-ssm",
        Parameters={"commands": [command], "workingDirectory": ["/opt/usdc"],
                    "executionTimeout": ["1800"]},
    )
    return _wait_and_print(ssm, response["Command"]["CommandId"], out["instance_id"])


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--profile", default="usdc-sandbox")
    p.add_argument("--region", default="eu-central-1")
    sub = p.add_subparsers(dest="command", required=True)
    for name in ("deploy", "render-env"):
        sub.add_parser(name).add_argument("--mode", choices=MODES, required=True)
    sub.add_parser("ssm").add_argument("shell_command")
    args = p.parse_args(argv)

    if args.command == "render-env":  # on the instance, inside the image: no AWS calls
        params = {"mode": args.mode, **{k: os.environ[k] for k in ENV_KEYS if k in os.environ}}
        text = render_env(params)
        print(describe(params), end="", file=sys.stderr)
        print(text, end="")
        return 0

    import boto3

    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    if args.command == "deploy":
        return deploy(session, args.mode)
    return run_remote(session, args.shell_command)


if __name__ == "__main__":
    raise SystemExit(main())
