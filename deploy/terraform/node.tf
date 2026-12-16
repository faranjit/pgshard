locals {
  # Pinned together: the k3s release and the sha256 of install.sh at that tag.
  # To move to a newer k3s, change both, then replace the node on purpose.
  k3s_version           = "v1.37.3+k3s1"
  k3s_install_sh_sha256 = "ed01f89fd977bf20ac1516bbebf8370bf3ddbaa55dac8aba610956a4c78cc00b"
}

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

  user_data = templatefile("${path.module}/k3s-install.sh.tftpl", {
    k3s_version    = local.k3s_version
    install_sha256 = local.k3s_install_sh_sha256
  })

  # cloud-init runs user data once, on first boot. Applying a changed script in
  # place only stops and starts the node; the new script does not run.
  # To run it, replace the node on purpose with terraform apply -replace (data on it is lost).
  user_data_replace_on_change = false

  tags = {
    Name = "pgshard-node-${count.index}"
  }
}
