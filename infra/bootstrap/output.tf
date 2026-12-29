output "state_bucket_name" {
  description = "Name of Teeraform state bucket"
  value       = aws_s3_bucket.state.id
}

output "state_bucket_arn" {
  description = "Arn of Teeraform state bucket"
  value       = aws_s3_bucket.state.arn
}

# output "region" {
#   description = "Default Region for Resources"
#   value = var.region
# }