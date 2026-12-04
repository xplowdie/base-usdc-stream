"""Leftover check after `make aws-down`: everything that still costs money must be reported."""

import boto3
from botocore.stub import Stubber

from ops.aws_check import Inventory, collect_inventory, find_leftovers

STATE_BUCKET = "usdc-stream-tfstate-123456789012"
TAG_FILTER = [{"Name": "tag:project", "Values": ["base-usdc-stream"]}]


def item(id_, state, **tags):
    return {"id": id_, "state": state, "tags": tags}


def test_empty_inventory_is_clean():
    assert find_leftovers(Inventory(), keep={STATE_BUCKET}) == []


def test_finds_drill_instance():
    inv = Inventory(db_instances=[item("usdc-drill-20261210", "available")])
    assert find_leftovers(inv, keep=set()) == ["rds db_instance usdc-drill-20261210 available"]


def test_finds_retained_backup():
    inv = Inventory(retained_backups=[item("db-ABC", "retained")])
    assert find_leftovers(inv, keep=set()) == ["rds retained_backup db-ABC retained"]


def test_ignores_terminated_and_deleted():
    inv = Inventory(
        instances=[item("i-0abc", "terminated", project="base-usdc-stream")],
        nat_gateways=[item("nat-0abc", "deleted")],
    )
    assert find_leftovers(inv, keep=set()) == []


def test_ignores_base_stack():
    inv = Inventory(buckets=[item(STATE_BUCKET, "exists", project="base-usdc-stream")])
    assert find_leftovers(inv, keep={STATE_BUCKET}) == []


def test_finds_untagged_nat_and_eip():
    inv = Inventory(
        nat_gateways=[item("nat-0def", "available")],
        addresses=[item("eipalloc-0def", "unassociated")],
    )
    assert find_leftovers(inv, keep=set()) == [
        "ec2 address eipalloc-0def unassociated",
        "ec2 nat_gateway nat-0def available",
    ]


def test_finds_available_volume_and_manual_snapshot():
    inv = Inventory(
        volumes=[item("vol-0abc", "available")],
        db_snapshots=[item("snap-1", "available")],
    )
    assert find_leftovers(inv, keep=set()) == [
        "ec2 volume vol-0abc available",
        "rds db_snapshot snap-1 available",
    ]


class FakeSession:
    def __init__(self, clients):
        self._clients = clients

    def client(self, name):
        return self._clients[name]


def _client(name):
    return boto3.client(
        name,
        region_name="eu-central-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    )


def test_collect_uses_stubbed_calls():
    ec2, rds, s3 = _client("ec2"), _client("rds"), _client("s3")
    with Stubber(ec2) as e, Stubber(rds) as r, Stubber(s3) as s:
        e.add_response(
            "describe_instances",
            {
                "Reservations": [
                    {
                        "Instances": [
                            {
                                "InstanceId": "i-0abc",
                                "State": {"Name": "running", "Code": 16},
                                "Tags": [{"Key": "project", "Value": "base-usdc-stream"}],
                            }
                        ]
                    }
                ]
            },
            {},
        )
        e.add_response(
            "describe_volumes",
            {"Volumes": [{"VolumeId": "vol-0abc", "State": "available"}]},
            {},
        )
        e.add_response(
            "describe_addresses", {"Addresses": [{"AllocationId": "eipalloc-1"}]}, {}
        )
        e.add_response(
            "describe_nat_gateways",
            {"NatGateways": [{"NatGatewayId": "nat-1", "State": "deleted"}]},
            {},
        )
        e.add_response(
            "describe_vpcs",
            {"Vpcs": [{"VpcId": "vpc-1", "State": "available"}]},
            {"Filters": TAG_FILTER},
        )
        r.add_response(
            "describe_db_instances",
            {
                "DBInstances": [
                    {"DBInstanceIdentifier": "usdc-pg", "DBInstanceStatus": "available"}
                ]
            },
            {},
        )
        r.add_response(
            "describe_db_snapshots",
            {"DBSnapshots": [{"DBSnapshotIdentifier": "snap-1", "Status": "available"}]},
            {"SnapshotType": "manual"},
        )
        r.add_response(
            "describe_db_instance_automated_backups",
            {
                "DBInstanceAutomatedBackups": [
                    {"DbiResourceId": "db-ABC", "Status": "retained"},
                    {"DbiResourceId": "db-LIVE", "Status": "active"},
                ]
            },
            {},
        )
        s.add_response(
            "list_buckets",
            {"Buckets": [{"Name": STATE_BUCKET}, {"Name": "usdc-stream-artifacts-x"}]},
            {},
        )
        inv = collect_inventory(FakeSession({"ec2": ec2, "rds": rds, "s3": s3}))

    assert inv.instances == [item("i-0abc", "running", project="base-usdc-stream")]
    assert inv.volumes == [item("vol-0abc", "available")]
    assert inv.addresses == [item("eipalloc-1", "unassociated")]
    assert inv.nat_gateways == [item("nat-1", "deleted")]
    assert inv.vpcs == [item("vpc-1", "available")]
    assert inv.db_instances == [item("usdc-pg", "available")]
    assert inv.db_snapshots == [item("snap-1", "available")]
    assert inv.retained_backups == [item("db-ABC", "retained")]
    assert [b["id"] for b in inv.buckets] == [STATE_BUCKET, "usdc-stream-artifacts-x"]
    assert find_leftovers(inv, keep={STATE_BUCKET}) == [
        "ec2 address eipalloc-1 unassociated",
        "ec2 instance i-0abc running",
        "ec2 volume vol-0abc available",
        "ec2 vpc vpc-1 available",
        "rds db_instance usdc-pg available",
        "rds db_snapshot snap-1 available",
        "rds retained_backup db-ABC retained",
        "s3 bucket usdc-stream-artifacts-x exists",
    ]
