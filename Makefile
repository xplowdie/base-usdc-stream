.PHONY: up down topics schema test test-integration reorg-demo probe aws-check

TOPICS := base.usdc.transfers base.blocks demo.usdc.transfers demo.blocks
KAFKA_TOPICS := docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092

# Kafka + ClickHouse on 127.0.0.1 (data kept in named volumes; `make down` keeps them).
up:
	docker compose up -d --wait

down:
	docker compose down

# Explicit topics: one partition each (the finalize gate relies on it), kept forever.
topics:
	@for t in $(TOPICS); do \
		$(KAFKA_TOPICS) --create --if-not-exists --topic $$t \
			--partitions 1 --replication-factor 1 --config retention.ms=-1 >/dev/null; \
	done
	@for t in $(TOPICS); do \
		n=$$($(KAFKA_TOPICS) --describe --topic $$t | grep -c 'Partition: '); \
		if [ "$$n" != 1 ]; then echo "$$t has $$n partitions, expected 1"; exit 1; fi; \
		echo "$$t: 1 partition"; \
	done

# Render clickhouse/schema.sql.in into clickhouse/init/ (default + demo).
schema:
	uv run python scripts/render_schema.py

test:
	uv run --extra aws pytest -m "not integration"

test-integration:
	uv run pytest -m integration

# The correction path end to end on demo.* only (no HyperSync token). Exit 1 if wrong.
reorg-demo:
	uv run python -m usdc_stream.cli reorg-demo

# Account-wide leftover check (read-only). Exit 1 if anything that costs money is still there.
aws-check:
	uv run --extra aws python -m ops.aws_check --profile usdc-sandbox

# Record facts in docs/FACTS.md and the HyperSync fixture (by hand, daytime; needs .env).
probe:
	uv run python scripts/probe.py
