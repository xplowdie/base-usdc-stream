output "state_bucket" {
  description = "Bucket for the main stack's state; goes into infra/aws/main/backend.hcl."
  value       = aws_s3_bucket.state.bucket
}

output "budget_name" {
  value = aws_budgets_budget.monthly.name
}
