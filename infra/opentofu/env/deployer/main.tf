locals {
  account       = split(":", var.trust_anchor_arn)[4]
  region        = "us-east-2"
  prefix        = "cnesdata-prod"
  name          = "${local.prefix}-promotion"
  jenkins_cn    = "cnesdata-jenkins"
  iam           = "arn:aws:iam::${local.account}"
  role_arn      = "${local.iam}:role/${local.name}"
  product_roles = "${local.iam}:role/${local.prefix}-*"
  boundary_arn  = "${local.iam}:policy/${local.prefix}-workload-boundary"
  own_policies  = "${local.iam}:policy/${local.name}-*"
  roles = {
    for key in ["processor-unit", "processor-recovery", "processor-audit", "processor-execution",
    "step-functions", "canary-verifier"] : key => "${local.iam}:role/${local.prefix}-${key}"
  }
}

resource "aws_iam_role" "promotion" {
  name                 = local.name
  description          = "Jenkins promotion of env/prod through Roles Anywhere."
  max_session_duration = 3600
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "rolesanywhere.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:SetSourceIdentity", "sts:TagSession"]
      Condition = {
        ArnEquals = { "aws:SourceArn" = var.trust_anchor_arn }
        StringEquals = {
          "aws:SourceAccount"               = local.account
          "aws:PrincipalTag/x509Subject/CN" = local.jenkins_cn
        }
      }
    }]
  })
}

resource "aws_rolesanywhere_profile" "promotion" {
  name                     = local.name
  enabled                  = true
  role_arns                = [aws_iam_role.promotion.arn]
  duration_seconds         = 3600
  accept_role_session_name = false
}

resource "aws_iam_policy" "workload_boundary" {
  name        = "${local.prefix}-workload-boundary"
  description = "Permissions boundary of every role env/prod creates."
  policy      = jsonencode({ Version = "2012-10-17", Statement = local.boundary_statements })
}

resource "aws_iam_policy" "promotion" {
  for_each = local.promotion_policies

  name        = "${local.name}-${each.key}"
  description = "Jenkins promotion: ${each.key}."
  policy      = jsonencode({ Version = "2012-10-17", Statement = each.value })
}

resource "aws_iam_role_policy_attachment" "promotion" {
  for_each = aws_iam_policy.promotion

  role       = aws_iam_role.promotion.name
  policy_arn = each.value.arn
}
