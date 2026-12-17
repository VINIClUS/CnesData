locals {
  api_name    = "${local.prefix}-api"
  api_cn      = "cnesdata-prod-api"
  api_san_uri = "spiffe://cnesdata/prod/api"
}

resource "aws_rolesanywhere_trust_anchor" "ca" {
  provider = aws.identity

  name    = "${local.prefix}-ra-ca"
  enabled = true
  source {
    source_type = "CERTIFICATE_BUNDLE"
    source_data {
      x509_certificate_data = var.api_identity.ca_certificate_pem
    }
  }

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_iam_role" "api" {
  provider = aws.identity

  name                 = local.api_name
  max_session_duration = 3600
  # Inline policy cnesdata-prod-api-runtime belongs to env/prod (runtime-iam), never to this root.
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "rolesanywhere.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:SetSourceIdentity", "sts:TagSession"]
      Condition = {
        ArnEquals = { "aws:SourceArn" = aws_rolesanywhere_trust_anchor.ca.arn }
        StringEquals = {
          "aws:SourceAccount"               = local.account
          "aws:PrincipalTag/x509Subject/CN" = local.api_cn
          "aws:PrincipalTag/x509SAN/URI"    = local.api_san_uri
        }
        DateLessThan = { "aws:CurrentTime" = var.api_identity.crl_next_update }
      }
    }]
  })

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_rolesanywhere_profile" "api" {
  provider = aws.identity

  name                     = local.api_name
  enabled                  = true
  role_arns                = [aws_iam_role.api.arn]
  duration_seconds         = 3600
  accept_role_session_name = false

  lifecycle {
    prevent_destroy = true
  }
}
