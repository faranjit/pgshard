# Who may assume the role: only the EC2 service, on behalf of our instances.
data "aws_iam_policy_document" "node_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "node" {
  name               = "pgshard-node"
  description        = "pgshard node: SSM Session Manager only"
  assume_role_policy = data.aws_iam_policy_document.node_assume.json
}

# The only permissions the node gets: register with SSM and carry sessions.
resource "aws_iam_role_policy_attachment" "node_ssm" {
  role       = aws_iam_role.node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# EC2 takes an instance profile, not a role.
# The profile is the wrapper that puts the role's credentials into the instance metadata service.
resource "aws_iam_instance_profile" "node" {
  name = "pgshard-node"
  role = aws_iam_role.node.name
}
