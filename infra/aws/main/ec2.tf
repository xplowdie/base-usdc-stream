# The EC2 instance that runs the same docker compose as the laptop.
# Reachable only through SSM: the security group has no inbound rule at all.

locals {
  # pinned plugin releases (>= 2 weeks old when chosen), checked against the releases' checksums.txt
  compose_version = "v5.7.2"
  compose_sha256  = "e14235d9c622c5bd57eb8adeed4a0f7308c7f3862e6812dd843f6fe27f1307cc"
  buildx_version  = "v0.39.1"
  buildx_sha256   = "903090816da68f8bc1a2ff5346dd163a5adacfce4548d003c75df42cd47a9bf4"
}

data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

resource "aws_security_group" "ec2" {
  name        = "usdc-stream-ec2"
  description = "EC2: no inbound rules; outbound HTTPS only"
  vpc_id      = aws_vpc.main.id
}

# Docker images, GitHub releases, dnf, SSM, HyperSync and the Base RPC all use HTTPS.
resource "aws_vpc_security_group_egress_rule" "ec2_https" {
  security_group_id = aws_security_group.ec2.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_instance" "app" {
  ami                                  = data.aws_ssm_parameter.al2023.insecure_value
  instance_type                        = var.instance_type
  subnet_id                            = aws_subnet.public[0].id
  vpc_security_group_ids               = [aws_security_group.ec2.id]
  associate_public_ip_address          = true # outbound only; nothing listens on it
  iam_instance_profile                 = aws_iam_instance_profile.ec2.name
  instance_initiated_shutdown_behavior = "stop" # with `shutdown -h +240` in user_data

  user_data = templatefile("${path.module}/user_data.sh.tftpl", {
    compose_version = local.compose_version
    compose_sha256  = local.compose_sha256
    buildx_version  = local.buildx_version
    buildx_sha256   = local.buildx_sha256
  })
  user_data_replace_on_change = true

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required" # IMDSv2 only: a PUT with a header first, so SSRF cannot get a token
    http_put_response_hop_limit = 2          # containers reach IMDS (pg_bootstrap, ClickHouse S3 backups)
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = 30
    encrypted             = true
    delete_on_termination = true
  }

  tags = { Name = "usdc-stream" }
}
