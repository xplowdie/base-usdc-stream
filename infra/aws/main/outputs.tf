output "instance_id" {
  value = aws_instance.app.id
}

output "artifacts_bucket" {
  value = aws_s3_bucket.artifacts.bucket
}

output "ec2_security_group_id" {
  value = aws_security_group.ec2.id
}

output "private_subnet_ids" {
  value = aws_subnet.private[*].id
}

output "region" {
  value = var.region
}
