output "role_arn" {
  description = "Jenkins promotion role: CNESDATA_RA_ROLE_ARN."
  value       = aws_iam_role.promotion.arn
}

output "profile_arn" {
  description = "Dedicated Roles Anywhere profile: CNESDATA_RA_PROFILE_ARN."
  value       = aws_rolesanywhere_profile.promotion.arn
}

output "trust_anchor_arn" {
  description = "Trust anchor adopted from delivery: CNESDATA_RA_TRUST_ANCHOR_ARN."
  value       = aws_rolesanywhere_trust_anchor.ca.arn
}
