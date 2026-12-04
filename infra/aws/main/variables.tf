variable "region" {
  type    = string
  default = "eu-central-1"
}

variable "profile" {
  description = "AWS CLI profile (set up with `aws login`)."
  type        = string
  default     = "usdc-sandbox"
}

variable "instance_type" {
  description = "Free-plan eligible; t4g.large was refused on the Free plan (docs/FACTS.md)."
  type        = string
  default     = "m7i-flex.large"
}
