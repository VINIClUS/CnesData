variable "trust_anchor_arn" {
  description = "Existing Roles Anywhere trust anchor that issues the Jenkins certificate."
  type        = string
  nullable    = false

  validation {
    condition = can(regex(
      "^arn:aws:rolesanywhere:us-east-2:[0-9]{12}:trust-anchor/[0-9a-f-]{36}$",
      var.trust_anchor_arn,
    ))
    error_message = "trust_anchor_arn=expected_us_east_2_trust_anchor"
  }
}

variable "state" {
  description = "Shared OpenTofu state bucket and the KMS key that may encrypt it."
  type = object({
    bucket_name = string
    kms_key_arn = string
  })
  nullable = false

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.state.bucket_name))
    error_message = "state_bucket_name=expected_s3_bucket_name"
  }

  validation {
    condition = can(regex(
      "^arn:aws:kms:us-east-2:[0-9]{12}:key/[0-9a-f-]{36}$", var.state.kms_key_arn,
    )) && try(split(":", var.state.kms_key_arn)[4] == split(":", var.trust_anchor_arn)[4], false)
    error_message = "state_kms_key_arn=expected_same_account_key"
  }
}

variable "static_web" {
  description = "Dashboard bucket, distribution, OAC and certificate managed by env/prod."
  type = object({
    bucket_name              = string
    distribution_id          = string
    origin_access_control_id = string
    certificate_arn          = string
  })
  nullable = false

  validation {
    condition     = can(regex("^cnesdata-prod-[a-z0-9-]+$", var.static_web.bucket_name))
    error_message = "static_web_bucket=expected_product_bucket"
  }

  validation {
    condition     = can(regex("^E[A-Z0-9]{8,20}$", var.static_web.distribution_id))
    error_message = "static_web_distribution=expected_cloudfront_id"
  }

  validation {
    condition     = can(regex("^E[A-Z0-9]{8,20}$", var.static_web.origin_access_control_id))
    error_message = "static_web_origin_access_control=expected_cloudfront_id"
  }

  validation {
    condition = can(regex(
      "^arn:aws:acm:us-east-1:[0-9]{12}:certificate/[0-9a-f-]{36}$",
      var.static_web.certificate_arn,
      )) && try(
      split(":", var.static_web.certificate_arn)[4] == split(":", var.trust_anchor_arn)[4], false
    )
    error_message = "static_web_certificate=expected_same_account_us_east_1_certificate"
  }
}

variable "cognito_user_pool_arn" {
  description = "CnesData Cognito user pool managed by env/prod; the only pool the role reads."
  type        = string
  nullable    = false

  validation {
    condition = can(regex(
      "^arn:aws:cognito-idp:us-east-2:[0-9]{12}:userpool/us-east-2_[0-9A-Za-z]+$",
      var.cognito_user_pool_arn,
      )) && try(
      split(":", var.cognito_user_pool_arn)[4] == split(":", var.trust_anchor_arn)[4], false
    )
    error_message = "cognito_user_pool_arn=expected_same_account_us_east_2_pool"
  }
}
