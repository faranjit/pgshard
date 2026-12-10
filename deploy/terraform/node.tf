resource "aws_instance" "node" {
  count                  = var.node_count
  ami                    = var.ami_id
  instance_type          = "t3.medium"
  subnet_id              = aws_subnet.public.id
  vpc_security_group_ids = [aws_security_group.node.id]
  iam_instance_profile   = aws_iam_instance_profile.node.name

  # Burst credits: "standard" throttles to the 20% baseline when credits run
  # out instead of billing for extra CPU like "unlimited" does.
  credit_specification {
    cpu_credits = "standard"
  }

  # IMDSv2 only: a metadata request needs a session token from a PUT first.
  # Hop limit 1 keeps the token from crossing into pod network namespaces,
  # so pods cannot pick up the node role's credentials.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = 50
    encrypted             = true
    delete_on_termination = true
  }

  # A changed user data script does nothing to a running node.
  # Replace the node on purpose with terraform apply -replace (data on it is lost).
  user_data_replace_on_change = false

  tags = {
    Name = "pgshard-node-${count.index}"
  }
}
