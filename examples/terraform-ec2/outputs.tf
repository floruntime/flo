output "instance_id" {
  value = aws_instance.flo.id
}

output "public_ip" {
  value = aws_instance.flo.public_ip
}

output "wire_endpoint" {
  description = "Flo wire protocol endpoint (for SDKs and CLI), from hosts in clients_cidr inside the VPC"
  value       = "${aws_instance.flo.private_ip}:9000"
}

output "wire_ssh_tunnel" {
  description = "SSH command that forwards Flo's client port to the same port on your machine"
  value       = "ssh -i ~/.ssh/${var.key_name}.pem -N -L 9000:127.0.0.1:9000 ubuntu@${aws_instance.flo.public_ip}"
}

output "dashboard_url" {
  description = "Flo dashboard URL: the local end of the SSH tunnel (run dashboard_ssh_tunnel first); the dashboard is bound to the instance's loopback"
  value       = "http://127.0.0.1:9002"
}

output "dashboard_ssh_tunnel" {
  description = "SSH command that forwards the instance's loopback-bound dashboard to the same port on your machine"
  value       = "ssh -i ~/.ssh/${var.key_name}.pem -N -L 9002:127.0.0.1:9002 ubuntu@${aws_instance.flo.public_ip}"
}

output "metrics_url" {
  description = "Prometheus metrics endpoint, from hosts in clients_cidr inside the VPC"
  value       = "http://${aws_instance.flo.private_ip}:9001/metrics"
}

output "ssh_command" {
  value = "ssh -i ~/.ssh/${var.key_name}.pem ubuntu@${aws_instance.flo.public_ip}"
}
