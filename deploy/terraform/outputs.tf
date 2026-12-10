output "instance_ids" {
  description = "Node instance ids."
  value       = aws_instance.node[*].id
}

output "ssm_shell" {
  description = "Open a shell on each node through SSM Session Manager."
  value = [
    for id in aws_instance.node[*].id :
    "aws ssm start-session --region ${var.region} --target ${id}"
  ]
}

output "ssm_kubectl_tunnel" {
  description = "Forward local port 6443 to the k3s API on each node."
  value = [
    for id in aws_instance.node[*].id :
    "aws ssm start-session --region ${var.region} --target ${id} --document-name AWS-StartPortForwardingSession --parameters '{\"portNumber\":[\"6443\"],\"localPortNumber\":[\"6443\"]}'"
  ]
}
