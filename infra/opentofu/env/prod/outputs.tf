output "cloudfront_domain_name" {
  description = "CloudFront domain placeholder until the static-web module exists."
  value       = null
}

output "cloudfront_distribution_id" {
  description = "CloudFront distribution placeholder until the static-web module exists."
  value       = null
}

output "acm_dns_validation_records" {
  description = "ACM DNS validation placeholder until the static-web module exists."
  value       = null
}

output "api_loopback_contract" {
  description = "API loopback placeholder until the serving modules exist."
  value       = null
}

output "processor_repository_uri" {
  description = "Own private repository URI for processor images."
  value       = module.processor_registry.repository_uri
}

output "processor_task_definition_arns" {
  description = "Exact registered processor revision ARNs by mode; empty before an image digest."
  value       = module.processing.task_definition_arns
}

output "processor_container_name" {
  description = "Container name used by registered processor tasks."
  value       = module.processing.processor_container_name
}

output "processor_task_role_arns" {
  description = "Processor task identity ARNs by mode."
  value       = module.runtime_iam.task_role_arns
}

output "processor_task_role_names" {
  description = "Processor task identity names by mode."
  value       = module.runtime_iam.task_role_names
}

output "processor_execution_role_arn" {
  description = "Shared execution identity ARN for processor tasks."
  value       = module.runtime_iam.execution_role_arn
}

output "processor_execution_role_name" {
  description = "Shared execution identity name for processor tasks."
  value       = module.runtime_iam.execution_role_name
}
