# One network, one zone for everything that talks a lot, and no NAT gateway: the
# private machines reach S3 through a gateway endpoint, which is free, and
# nothing else outside. The package repository of Amazon Linux 2023 is in S3, so
# this is enough to install Docker.

locals {
  network = "10.0.0.0/16"
  subnets = {
    public  = "10.0.0.0/24" # only the control host
    servers = "10.0.1.0/24" # the backend
    test    = "10.0.2.0/24" # LiveKit, coturn and the workers: all that coturn may relay to
    standby = "10.0.3.0/24" # second zone, only for the second copies of the databases
  }
}

resource "aws_vpc" "main" {
  cidr_block           = local.network
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = local.project }
}

resource "aws_subnet" "all" {
  for_each          = local.subnets
  vpc_id            = aws_vpc.main.id
  cidr_block        = each.value
  availability_zone = each.key == "standby" ? var.standby_zone : var.zone
  tags              = { Name = "${local.project}-${each.key}" }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = local.project }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
  tags = { Name = "${local.project}-public" }
}

# No route out of the network, except to S3.
resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${local.project}-private" }
}

resource "aws_route_table_association" "all" {
  for_each       = local.subnets
  subnet_id      = aws_subnet.all[each.key].id
  route_table_id = each.key == "public" ? aws_route_table.public.id : aws_route_table.private.id
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.public.id, aws_route_table.private.id]
  tags              = { Name = "${local.project}-s3" }
}
