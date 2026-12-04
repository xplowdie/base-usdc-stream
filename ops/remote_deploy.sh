#!/usr/bin/env bash
# Runs on the EC2 instance as root, from the release directory, through `make aws-deploy` (SSM).
#   demo: start Kafka + ClickHouse, create the topics, run the reorg demo once
#   run:  the same, then the ingester in the background (the live loop arrives with Task 7)
# Secrets are read here and never printed: the ClickHouse password is generated once per
# instance (it lives as long as the instance's ClickHouse data); the HyperSync token comes from
# SSM and may be missing in demo mode. The .env is written 600 by the image's own render-env.
set -euo pipefail
mode="${1:?usage: remote_deploy.sh demo|run}"
cd "$(dirname "$0")/.."

cloud-init status --wait >/dev/null   # docker, the compose plugins and make come from user_data

umask 077
secret=/opt/usdc/clickhouse-password
[ -s "$secret" ] || openssl rand -hex 24 > "$secret"
CLICKHOUSE_PASSWORD="$(cat "$secret")"
grafana_secret=/opt/usdc/clickhouse-grafana-password   # the read-only user `grafana`
[ -s "$grafana_secret" ] || openssl rand -hex 24 > "$grafana_secret"
CLICKHOUSE_GRAFANA_PASSWORD="$(cat "$grafana_secret")"
HYPERSYNC_TOKEN="$(aws ssm get-parameter --name /usdc-stream/hypersync-token --with-decryption \
  --query Parameter.Value --output text 2>/dev/null || true)"
export CLICKHOUSE_PASSWORD CLICKHOUSE_GRAFANA_PASSWORD HYPERSYNC_TOKEN

docker compose --profile app build --quiet ingester
docker run --rm -e CLICKHOUSE_PASSWORD -e CLICKHOUSE_GRAFANA_PASSWORD -e HYPERSYNC_TOKEN \
  --entrypoint /opt/venv/bin/python usdc-stream-ingester:latest \
  -m ops.deploy render-env --mode "$mode" > .env.new
mv .env.new .env

docker compose up -d --wait kafka clickhouse
make topics
docker compose --profile app run --rm ingester reorg-demo
if [ "$mode" = run ]; then
  docker compose --profile app up -d ingester
fi
