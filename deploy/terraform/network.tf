resource "aws_vpc" "main" {
  cidr_block = "10.40.0.0/16"

  tags = {
    Name = "pgshard"
  }
}

# Egress for the node: k3s image pulls, the SSM agent, OTLP export.
# There is no NAT gateway, so the subnet is public.
resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name = "pgshard"
  }
}

resource "aws_subnet" "public" {
  vpc_id            = aws_vpc.main.id
  cidr_block        = "10.40.1.0/24"
  availability_zone = "${var.region}a"

  # The node needs a public IPv4 to reach the internet without a NAT gateway.
  # Nothing reaches it from outside: the security group has no ingress rules.
  map_public_ip_on_launch = true

  tags = {
    Name = "pgshard-public"
  }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }

  tags = {
    Name = "pgshard-public"
  }
}

resource "aws_route_table_association" "public" {
  subnet_id      = aws_subnet.public.id
  route_table_id = aws_route_table.public.id
}

# No ingress rules: nothing reaches the node from outside.
# Shell and kubectl go through SSM Session Manager, which the node opens outbound.
resource "aws_security_group" "node" {
  name        = "pgshard-node"
  description = "pgshard node: no ingress, all egress"
  vpc_id      = aws_vpc.main.id

  tags = {
    Name = "pgshard-node"
  }
}

# Egress for image pulls, the SSM agent and OTLP export.
resource "aws_vpc_security_group_egress_rule" "node_all" {
  security_group_id = aws_security_group.node.id
  description       = "All outbound IPv4"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}
