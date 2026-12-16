output "static_promotion_iam_contract" {
  description = "Private static IAM references and commitments, or null when disabled."
  sensitive   = true
  value       = module.runtime_iam.static_promotion_iam_contract
}

output "mode_canary_capabilities" {
  description = "Private commitments of the exact owner-bound mode capabilities, or null."
  sensitive   = true
  value       = module.runtime_iam.mode_canary_capabilities
}

output "demo_seed_iam_contract" {
  description = "Unmodified dedicated demo seed IAM contract, or null."
  value       = module.runtime_iam.demo_seed_iam_contract
}

output "cloudfront_domain_name" {
  description = "CloudFront distribution hostname for the static web product."
  value       = module.static_web.distribution_domain_name
}

output "cloudfront_distribution_id" {
  description = "CloudFront distribution ID for the static web product."
  value       = module.static_web.distribution_id
}

output "acm_dns_validation_records" {
  description = "DNS validation records returned by the apex ACM certificate."
  value = {
    for option in aws_acm_certificate.static_web.domain_validation_options : option.domain_name => {
      name  = option.resource_record_name
      type  = option.resource_record_type
      value = option.resource_record_value
    }
  }
}

output "api_loopback_contract" {
  description = "API loopback placeholder until the serving modules exist."
  value       = null
}

output "dashboard_runtime_env" {
  description = "Runtime environment consumed by the dashboard."
  value = {
    VITE_API_BASE_URL = module.static_web.api_base_url
  }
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

output "processor_cluster_arn" {
  description = "Own ECS processor cluster ARN."
  value       = module.processing.cluster_arn
}

output "processor_state_machine_arn" {
  description = "Active processor state-machine ARN, or null during bootstrap."
  value       = module.processing.state_machine_arn
}

output "processor_step_functions_role_id" {
  description = "Processor Step Functions execution role ID."
  value       = module.runtime_iam.step_functions_role_id
}

output "processor_step_functions_role_arn" {
  description = "Processor Step Functions execution role ARN."
  value       = module.runtime_iam.step_functions_role_arn
}

output "scheduler_schedule_arns" {
  description = "Recovery and audit schedule ARNs; empty until revisions are supplied."
  value       = module.schedulers.schedule_arns
}

output "scheduler_role_arns" {
  description = "Scheduler execution role ARNs by mode."
  value       = module.schedulers.scheduler_role_arns
}

output "scheduler_freeze_target_role_names" {
  description = "Scheduler roles a cost freeze may restrict (recovery only; audit excluded)."
  value       = module.schedulers.freeze_target_role_names
}

output "scheduler_task_hour_budget" {
  description = "Scheduled task-hours per 30 days (48 recovery + 48 audit) for the cost alarm."
  value       = module.schedulers.task_hour_budget
}

output "scheduler_alarm_names" {
  description = "Scheduler alarm names by kind and mode."
  value       = module.schedulers.alarm_names
}

output "athena_workgroup_name" {
  description = "Operator Athena workgroup name."
  value       = module.athena.workgroup_name
}

output "athena_cutoff_contract" {
  description = "Athena cutoff contract: window, per-query cutoff, in-flight and billing bounds."
  value       = module.athena.cutoff_contract
}

output "activation_blocking_preconditions" {
  description = "Preconditions that block activation until a human confirms them."
  value       = local.activation_blocking_preconditions
}

output "athena_cutoff_topic_arn" {
  description = "Cutoff SNS topic ARN: the Athena freeze hook for the shared Budget."
  value       = module.athena.cutoff_topic_arn
}

output "operator_alarm_topic_arn" {
  description = "Operator SNS topic ARN; humans subscribe through the infra-ansible handoff."
  value       = module.observability.operator_topic_arn
}

output "freeze_target_role_arns" {
  description = "Exact role ARNs the shared cost freeze may restrict."
  value       = local.freeze_target_role_arns
}

output "freeze_excluded_role_arns" {
  description = "Exact role ARNs the shared cost freeze must not restrict (audit, health, backup)."
  value       = local.freeze_excluded_role_arns
}

output "cognito_issuer" {
  description = "OIDC issuer of the Cognito pool: OIDC_ISSUER and the dashboard authority."
  value       = module.cognito.issuer
}

output "cognito_client_id" {
  description = "Public SPA client ID: the dashboard VITE_OIDC_CLIENT_ID."
  value       = module.cognito.client_id
}

output "cognito_domain" {
  description = "Managed prefix domain origin of the hosted UI."
  value       = module.cognito.domain
}

output "cognito_authorize_url" {
  description = "Absolute authorization endpoint of the hosted UI."
  value       = module.cognito.authorize_url
}

output "cognito_token_url" {
  description = "Absolute token endpoint of the hosted UI."
  value       = module.cognito.token_url
}

output "cognito_logout_url" {
  description = "Absolute logout endpoint of the hosted UI."
  value       = module.cognito.logout_url
}

locals {
  container_only_environment = ["BILLING_MODE", "TMPDIR", "PYTHONDONTWRITEBYTECODE"]
}

output "api_runtime_config" {
  description = "Non-secret API config.json: processor runtime settings plus OIDC."
  value = merge(
    {
      for name, value in module.processing.runtime_environment : name => value
      if !contains(local.container_only_environment, name)
    },
    {
      AUTH_MODE                   = "oidc"
      AWS_SERVING_URL_TTL_SECONDS = "300"
      OIDC_AUDIENCE               = module.cognito.audience
      OIDC_DOMAIN                 = module.cognito.domain
      OIDC_ISSUER                 = module.cognito.issuer
    },
  )
}

output "dashboard_bucket_name" {
  description = "Static web bucket that receives the dashboard dist."
  value       = module.static_web.bucket_name
}
