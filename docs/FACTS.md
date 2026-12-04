# Facts

Measured or checked values the code and README rely on. Each line says when and how it was checked.

## AWS

| Fact | Value | Checked |
|---|---|---|
| AWS CLI | 2.43.2, installed in `~/.local/aws-cli` (PGP signature of the zip verified, key `FB5D B77F D5C1 18B8 0511 ADA8 A631 0ACC 4672 475C`) | 2026-12-04 |
| `aws login` | needs AWS CLI ≥ 2.32.0; `--remote` prints a URL and asks for the code (for SSH hosts) | 2026-12-04, `aws login help` |
| Terraform | 1.17.3, `~/.local/bin/terraform` (`SHA256SUMS` signature verified with HashiCorp key `C874 011F 0AB4 0511 0D02 1055 3436 5D94 72D7 468F`, zip checksum OK) | 2026-12-04 |
