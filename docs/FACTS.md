# Facts

Measured or checked values the code and README rely on. Each line says when and how it was checked.

## AWS

| Fact | Value | Checked |
|---|---|---|
| AWS CLI | 2.43.2, installed in `~/.local/aws-cli` (PGP signature of the zip verified, key `FB5D B77F D5C1 18B8 0511 ADA8 A631 0ACC 4672 475C`) | 2026-12-04 |
| `aws login` | needs AWS CLI ≥ 2.32.0; `--remote` prints a URL and asks for the code (for SSH hosts) | 2026-12-04, `aws login help` |
| Terraform | 1.17.3, `~/.local/bin/terraform` (`SHA256SUMS` signature verified with HashiCorp key `C874 011F 0AB4 0511 0D02 1055 3436 5D94 72D7 468F`, zip checksum OK) | 2026-12-04 |
| Account plan | AWS Free plan (new account, credits, 6 months; joining AWS Organizations would switch it to Paid) | 2026-12-04 |
| RDS PostgreSQL | default engine version 18.3 (`describe-db-engine-versions --default-only`); `db.t4g.micro`, gp3, encrypted, backup retention 1 day: created in 7 min 42 s; `LatestRestorableTime` present (PITR works) | 2026-12-04, throwaway probe |
| RDS Multi-AZ | allowed on the Free plan: single-AZ → Multi-AZ modify took 9 min 31 s | 2026-12-04, throwaway probe |
| EC2 `t4g.large` | refused on the Free plan: `InvalidParameterCombination: The specified instance type is not eligible for Free Tier` | 2026-12-04 |
| EC2 instance type | `m7i-flex.large` (2 vCPU, 8 GiB, x86_64) is Free-tier eligible and launched in 13 s; chosen for the stack | 2026-12-04 |
| Free-tier eligible types (eu-central-1) | c7i-flex.large, m7i-flex.large, t3.micro, t3.small, t4g.micro, t4g.small, t8i.micro, t8i.small, t9g.micro, t9g.small | 2026-12-04, `describe-instance-types --filters Name=free-tier-eligible,Values=true` |
| Teardown | probe destroyed (RDS 3 min 22 s); `make aws-check` → 0 resources left; the RDS-managed master secret was removed with the instance | 2026-12-04 |
