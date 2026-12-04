# One VPC, two public subnets (EC2) and two private ones (RDS, AWS-5), in two zones.
# No NAT gateway: the instance reaches the internet through its own public IP, outbound only.

locals {
  cidr = "10.20.0.0/16"
  azs  = ["${var.region}a", "${var.region}b"]
}

resource "aws_vpc" "main" {
  cidr_block           = local.cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "usdc-stream" }
}

# The VPC's default security group, emptied: nothing can be attached to it by accident.
resource "aws_default_security_group" "default" {
  vpc_id = aws_vpc.main.id
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "usdc-stream" }
}

resource "aws_subnet" "public" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(local.cidr, 8, count.index) # 10.20.0.0/24, 10.20.1.0/24
  availability_zone = local.azs[count.index]
  tags              = { Name = "usdc-stream-public-${count.index}" }
}

# Private subnets use the VPC's main route table: local routes only, no way out.
resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(local.cidr, 8, 10 + count.index) # 10.20.10.0/24, 10.20.11.0/24
  availability_zone = local.azs[count.index]
  tags              = { Name = "usdc-stream-private-${count.index}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
  tags = { Name = "usdc-stream-public" }
}

resource "aws_route_table_association" "public" {
  count          = 2
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}
