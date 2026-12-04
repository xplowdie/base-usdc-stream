.PHONY: aws-check

# Account-wide leftover check (read-only). Exit 1 if anything that costs money is still there.
aws-check:
	uv run --extra aws python -m ops.aws_check --profile usdc-sandbox
