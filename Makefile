.PHONY: up down topics schema dashboard test test-integration reorg-demo rebuild report probe aws-check \
	aws-init aws-plan aws-up aws-down aws-deploy aws-ssm

TF_MAIN := terraform -chdir=infra/aws/main
MODE ?= demo
ALL_TOPICS := base.usdc.transfers base.blocks demo.usdc.transfers demo.blocks
KAFKA_TOPICS := docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092

# Kafka + ClickHouse on 127.0.0.1 (data kept in named volumes; `make down` keeps them).
up:
	docker compose up -d --wait

down:
	docker compose down

# Explicit topics: one partition each (the finalize gate relies on it), kept forever.
topics:
	@for t in $(ALL_TOPICS); do \
		$(KAFKA_TOPICS) --create --if-not-exists --topic $$t \
			--partitions 1 --replication-factor 1 --config retention.ms=-1 >/dev/null; \
	done
	@for t in $(ALL_TOPICS); do \
		n=$$($(KAFKA_TOPICS) --describe --topic $$t | grep -c 'Partition: '); \
		if [ "$$n" != 1 ]; then echo "$$t has $$n partitions, expected 1"; exit 1; fi; \
		echo "$$t: 1 partition"; \
	done

# Render clickhouse/schema.sql.in into clickhouse/init/ (default + demo).
schema:
	uv run python scripts/render_schema.py

# Render grafana/dashboards/usdc.json from sql/queries/ and grafana/panels/.
dashboard:
	uv run python scripts/render_dashboard.py

test:
	uv run --extra aws pytest -m "not integration"

test-integration:
	uv run pytest -m integration tests/integration

# The correction path end to end on demo.* only (no HyperSync token). Exit 1 if wrong.
reorg-demo:
	uv run python -m usdc_stream.cli reorg-demo

# Refill transfers and blocks of one database from its Kafka topics; events, watermark and
# coverage stay. Both names are required: DB=demo TOPICS=demo, or DB=default TOPICS=base CONFIRM=yes.
# Stop `run` first; it refuses while the live flow moved a watermark in the last 5 minutes.
rebuild:
	@test -n "$(DB)" && test -n "$(TOPICS)" || \
		{ echo "usage: make rebuild DB=demo TOPICS=demo  (DB=default TOPICS=base CONFIRM=yes)" >&2; exit 2; }
	uv run python -m usdc_stream.cli rebuild --db $(DB) --topics $(TOPICS)$(if $(CONFIRM), --yes)

# totalSupply() against mints - burns over the whole covered span, then sql/queries/.
# Exit 1 on a supply diff. DB=demo for the demo database (default: the live data).
report:
	uv run python -m usdc_stream.cli report$(if $(DB), --db $(DB))

# Account-wide leftover check (read-only). Exit 1 if anything that costs money is still there.
aws-check:
	uv run --extra aws python -m ops.aws_check --profile usdc-sandbox

# --- AWS (main stack). aws-up and aws-down create or destroy paid resources: run them on purpose. ---

# Once per laptop: the main stack's state lives in the base stack's bucket (backend.hcl, gitignored).
aws-init:
	$(TF_MAIN) init -backend-config=backend.hcl

aws-plan:
	$(TF_MAIN) plan

aws-up:
	$(TF_MAIN) apply

# Always ends with the account-wide check: 0 resources left, or exit 1.
aws-down:
	$(TF_MAIN) destroy
	$(MAKE) aws-check

# Ship HEAD to the instance and run it there: MODE=demo (reorg demo) or MODE=run.
aws-deploy:
	uv run --extra aws python -m ops.deploy deploy --mode $(MODE)

# One shell command on the instance, from /opt/usdc: make aws-ssm CMD="cd app && docker compose ps"
aws-ssm:
	@test -n "$$CMD" || { echo 'usage: make aws-ssm CMD="..."'; exit 2; }
	uv run --extra aws python -m ops.deploy ssm "$$CMD"

# Record facts in docs/FACTS.md and the HyperSync fixture (by hand, daytime; needs .env).
probe:
	uv run python scripts/probe.py
