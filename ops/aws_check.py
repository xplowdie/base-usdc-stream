"""After `make aws-down`: is anything left in the account that still costs money?

The check reads the account, not the Terraform state, because the things most likely to be
forgotten are the ones Terraform never created: a PITR drill instance, retained automated
backups, manual snapshots, a detached volume.

Rules (the account is a dedicated sandbox, so the check is strict):
- EC2 instances, EIPs, NAT gateways, RDS instances, manual snapshots, retained backups and
  S3 buckets are checked account-wide, whatever their tags; NAT gateways and EIPs cost money
  even when nobody tagged them.
- VPCs are checked by the project tag only, so the region's default VPC is not reported.
- Volumes are reported when `available` (detached); attached ones belong to an instance.
- `keep` holds what must survive a teardown: the base stack's state bucket.

Read-only: only describe/list calls.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field

PROJECT_TAG = {"Name": "tag:project", "Values": ["base-usdc-stream"]}

# states that mean "gone"; anything else is still there
_GONE = {
    "instances": {"terminated"},
    "nat_gateways": {"deleted"},
}


@dataclass
class Inventory:
    """Each list holds dicts with `id`, `state` and `tags`."""

    instances: list[dict] = field(default_factory=list)
    volumes: list[dict] = field(default_factory=list)
    addresses: list[dict] = field(default_factory=list)
    nat_gateways: list[dict] = field(default_factory=list)
    db_instances: list[dict] = field(default_factory=list)
    db_snapshots: list[dict] = field(default_factory=list)
    retained_backups: list[dict] = field(default_factory=list)
    buckets: list[dict] = field(default_factory=list)
    vpcs: list[dict] = field(default_factory=list)


# (inventory field, service, kind) in the order the report lists them
_KINDS = [
    ("addresses", "ec2", "address"),
    ("instances", "ec2", "instance"),
    ("nat_gateways", "ec2", "nat_gateway"),
    ("volumes", "ec2", "volume"),
    ("vpcs", "ec2", "vpc"),
    ("db_instances", "rds", "db_instance"),
    ("db_snapshots", "rds", "db_snapshot"),
    ("retained_backups", "rds", "retained_backup"),
    ("buckets", "s3", "bucket"),
]


def _item(id_: str, state: str, tags: list[dict] | None = None) -> dict:
    return {"id": id_, "state": state, "tags": {t["Key"]: t["Value"] for t in tags or []}}


def find_leftovers(inv: Inventory, keep: set[str]) -> list[str]:
    """Readable lines, one per leftover resource; an empty list means the account is clean."""
    lines = []
    for attr, service, kind in _KINDS:
        gone = _GONE.get(attr, set())
        for r in getattr(inv, attr):
            if r["id"] in keep or r["state"] in gone:
                continue
            if attr == "volumes" and r["state"] != "available":
                continue
            lines.append(f"{service} {kind} {r['id']} {r['state']}")
    return lines


def _pages(client, op: str, key: str, **kwargs):
    for page in client.get_paginator(op).paginate(**kwargs):
        yield from page.get(key, [])


def collect_inventory(session) -> Inventory:
    """Read the account with describe/list calls only."""
    ec2, rds, s3 = session.client("ec2"), session.client("rds"), session.client("s3")
    inv = Inventory()
    for res in _pages(ec2, "describe_instances", "Reservations"):
        for i in res.get("Instances", []):
            inv.instances.append(_item(i["InstanceId"], i["State"]["Name"], i.get("Tags")))
    for v in _pages(ec2, "describe_volumes", "Volumes"):
        inv.volumes.append(_item(v["VolumeId"], v["State"], v.get("Tags")))
    for a in ec2.describe_addresses().get("Addresses", []):
        state = "associated" if a.get("AssociationId") else "unassociated"
        id_ = a.get("AllocationId") or a.get("PublicIp")
        inv.addresses.append(_item(id_, state, a.get("Tags")))
    for n in _pages(ec2, "describe_nat_gateways", "NatGateways"):
        inv.nat_gateways.append(_item(n["NatGatewayId"], n["State"], n.get("Tags")))
    for v in _pages(ec2, "describe_vpcs", "Vpcs", Filters=[PROJECT_TAG]):
        inv.vpcs.append(_item(v["VpcId"], v["State"], v.get("Tags")))
    for d in _pages(rds, "describe_db_instances", "DBInstances"):
        inv.db_instances.append(_item(d["DBInstanceIdentifier"], d["DBInstanceStatus"]))
    for s in _pages(rds, "describe_db_snapshots", "DBSnapshots", SnapshotType="manual"):
        inv.db_snapshots.append(_item(s["DBSnapshotIdentifier"], s["Status"]))
    for b in _pages(
        rds, "describe_db_instance_automated_backups", "DBInstanceAutomatedBackups"
    ):
        if b["Status"] == "retained":
            inv.retained_backups.append(_item(b["DbiResourceId"], b["Status"]))
    for b in s3.list_buckets().get("Buckets", []):
        inv.buckets.append(_item(b["Name"], "exists"))
    return inv


def main(argv: list[str] | None = None) -> int:
    import boto3

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--profile", default="usdc-sandbox")
    p.add_argument("--region", default="eu-central-1")
    args = p.parse_args(argv)
    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    account = session.client("sts").get_caller_identity()["Account"]
    keep = {f"usdc-stream-tfstate-{account}"}
    left = find_leftovers(collect_inventory(session), keep)
    for line in left:
        print(line)
    print(f"{len(left)} resources left")
    return 1 if left else 0


if __name__ == "__main__":
    sys.exit(main())
