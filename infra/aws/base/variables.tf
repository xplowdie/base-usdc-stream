variable "region" {
  type    = string
  default = "eu-central-1"
}

variable "profile" {
  description = "AWS CLI profile (set up with `aws login`)."
  type        = string
  default     = "usdc-sandbox"
}

variable "monthly_limit_usd" {
  description = "Monthly budget in USD. Alerts at 20 % and 100 % actual, and 100 % forecast."
  type        = string
  default     = "5"
}

variable "alert_email" {
  description = "Where budget alerts go. Kept in terraform.tfvars, which git ignores."
  type        = string
}
