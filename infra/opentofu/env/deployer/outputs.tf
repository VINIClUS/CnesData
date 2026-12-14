output "role_arn" {
  description = "Jenkins promotion role: CNESDATA_RA_ROLE_ARN."
  value       = aws_iam_role.promotion.arn
}

output "profile_arn" {
  description = "Dedicated Roles Anywhere profile: CNESDATA_RA_PROFILE_ARN."
  value       = aws_rolesanywhere_profile.promotion.arn
}

output "trust_anchor_arn" {
  description = "Existing trust anchor, unmanaged here: CNESDATA_RA_TRUST_ANCHOR_ARN."
  value       = var.trust_anchor_arn
}

output "workload_boundary_arn" {
  description = "Permissions boundary every role created by env/prod must carry."
  value       = aws_iam_policy.workload_boundary.arn
}
