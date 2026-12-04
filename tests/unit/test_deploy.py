"""Delivery to EC2: the .env written on the instance, and the SSM command sent from the laptop.

The laptop never holds a secret: the SSM command carries only the bucket, the commit and the
mode; the instance reads the secrets itself (ops/remote_deploy.sh).
"""

import boto3
import pytest
from botocore.stub import Stubber

from ops.deploy import describe, remote_commands, render_env, send_deploy

SHA = "3d59a7259e4656cf2c496ec44e5d8509323012dc"
BUCKET = "usdc-stream-artifacts-123456789012"
REGION = "eu-central-1"
CMD_ID = "0b1c2d3e-4f50-6172-8394-a5b6c7d8e9f0"
PW = {"CLICKHOUSE_PASSWORD": "pw", "CLICKHOUSE_GRAFANA_PASSWORD": "gpw"}


def test_env_has_no_blank_token_for_run():
    with pytest.raises(ValueError, match="HYPERSYNC_TOKEN"):
        render_env({"mode": "run", "HYPERSYNC_TOKEN": "", **PW})


def test_env_allows_blank_token_for_demo():
    assert render_env({"mode": "demo", **PW}) == (
        "CLICKHOUSE_PASSWORD=pw\nCLICKHOUSE_GRAFANA_PASSWORD=gpw\nHYPERSYNC_TOKEN=\nMAX_MBPS=0\n"
        "QUIET_WINDOW=\n"
    )


def test_env_keeps_the_fixed_key_order():
    text = render_env({"QUIET_WINDOW": "18:45-20:30", "MAX_MBPS": "1.5",
                       "HYPERSYNC_TOKEN": "tok-1", **PW, "mode": "run"})
    assert [line.split("=")[0] for line in text.splitlines()] == [
        "CLICKHOUSE_PASSWORD", "CLICKHOUSE_GRAFANA_PASSWORD", "HYPERSYNC_TOKEN", "MAX_MBPS",
        "QUIET_WINDOW",
    ]


def test_env_needs_a_clickhouse_password():
    with pytest.raises(ValueError, match="^CLICKHOUSE_PASSWORD is empty"):
        render_env({"mode": "demo", **PW, "CLICKHOUSE_PASSWORD": ""})


def test_env_needs_its_own_grafana_password():
    # the read-only ClickHouse user `grafana` never shares the default user's password
    with pytest.raises(ValueError, match="^CLICKHOUSE_GRAFANA_PASSWORD is empty"):
        render_env({"mode": "demo", **PW, "CLICKHOUSE_GRAFANA_PASSWORD": ""})
    with pytest.raises(ValueError, match="must differ"):
        render_env({"mode": "demo", **PW, "CLICKHOUSE_GRAFANA_PASSWORD": "pw"})


@pytest.mark.parametrize("bad", ["a b", "a\nEXTRA=1", 'a"b', "a#b", "a$b", "a`b"])
def test_env_rejects_values_that_could_break_the_file(bad):
    with pytest.raises(ValueError, match="CLICKHOUSE_PASSWORD"):
        render_env({"mode": "demo", **PW, "CLICKHOUSE_PASSWORD": bad})


def test_env_rejects_an_unknown_mode():
    with pytest.raises(ValueError, match="mode"):
        render_env({"mode": "prod", **PW})


def test_env_never_logged():
    text = describe({"mode": "run", "HYPERSYNC_TOKEN": "tok-123", "CLICKHOUSE_PASSWORD": "pw-456",
                     "CLICKHOUSE_GRAFANA_PASSWORD": "gpw-789"})
    assert "HYPERSYNC_TOKEN=***" in text and "CLICKHOUSE_PASSWORD=***" in text
    assert "CLICKHOUSE_GRAFANA_PASSWORD=***" in text
    assert "tok-123" not in text and "pw-456" not in text and "gpw-789" not in text
    assert "HYPERSYNC_TOKEN=(empty)" in describe({"mode": "demo", **PW})


def test_remote_commands_carry_names_not_values():
    commands = remote_commands(BUCKET, SHA, "demo", REGION)
    joined = "\n".join(commands)
    assert f"s3://{BUCKET}/release-{SHA}.tar.gz" in joined
    assert "ops/remote_deploy.sh demo" in joined and "AWS_REGION=eu-central-1" in joined
    assert "TOKEN" not in joined and "PASSWORD" not in joined


@pytest.mark.parametrize("bucket,sha,mode,region", [
    (BUCKET, SHA + ";rm", "demo", REGION),
    (BUCKET, SHA[:7], "demo", REGION),
    ("bucket name", SHA, "demo", REGION),
    (BUCKET, SHA, "demo;id", REGION),
    (BUCKET, SHA, "demo", "eu-central-1;id"),
])
def test_remote_commands_refuse_anything_that_could_reach_the_shell(bucket, sha, mode, region):
    with pytest.raises(ValueError):
        remote_commands(bucket, sha, mode, region)


def test_send_deploy_sends_one_run_shell_script():
    ssm = boto3.client("ssm", region_name="eu-central-1", aws_access_key_id="x",
                       aws_secret_access_key="x")
    with Stubber(ssm) as stub:
        stub.add_response(
            "send_command",
            {"Command": {"CommandId": CMD_ID}},
            {
                "InstanceIds": ["i-0abc"],
                "DocumentName": "AWS-RunShellScript",
                "Comment": f"deploy {SHA[:7]} demo",
                "Parameters": {"commands": remote_commands(BUCKET, SHA, "demo", REGION),
                               "executionTimeout": ["1800"]},
            },
        )
        assert send_deploy(ssm, "i-0abc", BUCKET, SHA, "demo", REGION) == CMD_ID
