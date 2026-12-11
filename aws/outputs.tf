/*
EC2 instances
*/

output "control_plane_node_id" {
  description = "control plane node's id"
  value       = aws_instance.control_plane_node.id
}

# output "control_plane_node_eip" {
#   description = "control plane node's elastic ip"
#   value = aws_eip.control_plane_node_eip.public_ip
# }

output "worker_nodes_id" {
  description = "worker nodes's id"
  value       = aws_instance.worker_nodes[*].id
}

/*
S3
*/
output "s3_bucket" {
  description = "s3 bucket"
  value       = aws_s3_bucket.lake_bucket.bucket
}