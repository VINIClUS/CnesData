locals {
  state_bucket = "arn:aws:s3:::${var.state.bucket_name}"
  state_object = "${local.state_bucket}/cnesdata/prod/opentofu.tfstate"
  machine_arn  = "arn:aws:states:${local.region}:${local.account}:stateMachine:${local.prefix}"
  repository_arn = format(
    "arn:aws:ecr:%s:%s:repository/%s-processor", local.region, local.account, local.prefix,
  )
  static_bucket = "arn:aws:s3:::${var.static_web.bucket_name}"
  distribution_arn = format(
    "arn:aws:cloudfront::%s:distribution/%s", local.account, var.static_web.distribution_id,
  )

  # Reads with no useful resource scope, exactly the global list the delivery plan role proved
  # with a live IAM simulation (docs/runbooks/opentofu-prod-inputs.md has the reasons).
  global_reads = [
    "acm:ListCertificates", "cloudwatch:DescribeAlarmHistory", "cloudwatch:DescribeAlarms",
    "cloudwatch:ListTagsForResource", "cognito-idp:DescribeUserPoolDomain",
    "ec2:DescribeInternetGateways", "ec2:DescribeNetworkAcls", "ec2:DescribePrefixLists",
    "ec2:DescribeRouteTables", "ec2:DescribeSecurityGroupRules", "ec2:DescribeSecurityGroups",
    "ec2:DescribeSubnets", "ec2:DescribeVpcAttribute", "ec2:DescribeVpcEndpoints",
    "ec2:DescribeVpcs", "ecs:DescribeTaskDefinition", "logs:DescribeLogGroups",
    "states:ValidateStateMachineDefinition",
  ]
  arn = {
    regional = "${local.region}:${local.account}"
    cdn      = "arn:aws:cloudfront::${local.account}"
  }
  # Refresh reads of every other env/prod resource type, scoped to the product by ARN.
  scoped_reads = {
    ProductBuckets = {
      actions   = local.bucket_reads
      resources = ["arn:aws:s3:::${local.prefix}-*"]
    }
    ProductCertificate = {
      actions   = ["acm:DescribeCertificate", "acm:ListTagsForCertificate"]
      resources = [var.static_web.certificate_arn]
    }
    ProductCdn = {
      actions = [
        "cloudfront:DescribeFunction", "cloudfront:GetDistribution",
        "cloudfront:GetDistributionConfig", "cloudfront:GetFunction",
        "cloudfront:GetOriginAccessControl", "cloudfront:ListTagsForResource",
      ]
      resources = [
        local.distribution_arn, "${local.arn.cdn}:function/${local.prefix}-*",
        "${local.arn.cdn}:origin-access-control/${var.static_web.origin_access_control_id}",
      ]
    }
    ProductUserPool = {
      actions = [
        "cognito-idp:DescribeManagedLoginBranding",
        "cognito-idp:DescribeManagedLoginBrandingByClient", "cognito-idp:DescribeResourceServer",
        "cognito-idp:DescribeUserPool", "cognito-idp:DescribeUserPoolClient",
        "cognito-idp:GetUserPoolMfaConfig", "cognito-idp:ListTagsForResource",
        "cognito-idp:ListUserPoolClients",
      ]
      resources = [var.cognito_user_pool_arn]
    }
    ProductTables = {
      actions = [
        "dynamodb:DescribeContinuousBackups", "dynamodb:DescribeTable",
        "dynamodb:DescribeTimeToLive", "dynamodb:ListTagsOfResource",
      ]
      resources = ["arn:aws:dynamodb:${local.arn.regional}:table/${local.prefix}-*"]
    }
    ProductContainers = {
      actions = [
        "ecr:DescribeRepositories", "ecr:GetLifecyclePolicy", "ecr:ListTagsForResource",
        "ecs:DescribeClusters", "ecs:ListTagsForResource",
      ]
      resources = [
        "arn:aws:ecr:${local.arn.regional}:repository/${local.prefix}-*",
        "arn:aws:ecs:${local.arn.regional}:cluster/${local.prefix}-*",
        "arn:aws:ecs:${local.arn.regional}:task-definition/${local.prefix}-*",
      ]
    }
    ProductEvents = {
      actions = [
        "events:DescribeRule", "events:ListTagsForResource", "scheduler:GetSchedule",
        "scheduler:GetScheduleGroup", "scheduler:ListTagsForResource",
      ]
      resources = [
        "arn:aws:events:${local.arn.regional}:rule/${local.prefix}-*",
        "arn:aws:scheduler:${local.arn.regional}:schedule/${local.prefix}-*/*",
        "arn:aws:scheduler:${local.arn.regional}:schedule-group/${local.prefix}-*",
      ]
    }
    ProductRoles = {
      actions   = local.role_reads
      resources = [local.product_roles]
    }
    ProductFunctionsAndLogs = {
      actions = [
        "lambda:GetFunction", "lambda:GetFunctionCodeSigningConfig", "lambda:GetPolicy",
        "lambda:ListVersionsByFunction", "logs:DescribeMetricFilters",
        "logs:ListTagsForResource",
      ]
      resources = [
        "arn:aws:lambda:${local.arn.regional}:function:${local.prefix}-*",
        "arn:aws:logs:${local.arn.regional}:log-group:/ecs/${local.prefix}-*",
      ]
    }
    ProductMessaging = {
      actions = [
        "athena:GetWorkGroup", "athena:ListTagsForResource", "sns:GetSubscriptionAttributes",
        "sns:GetTopicAttributes", "sns:ListSubscriptionsByTopic", "sns:ListTagsForResource",
        "states:DescribeStateMachine", "states:ListStateMachineVersions",
        "states:ListTagsForResource",
      ]
      resources = [
        "arn:aws:athena:${local.arn.regional}:workgroup/${local.prefix}-*",
        "arn:aws:sns:${local.arn.regional}:${local.prefix}-*", local.machine_arn,
        "${local.machine_arn}:*",
      ]
    }
    ProductWebAcl = {
      actions   = ["wafv2:GetWebACL", "wafv2:ListTagsForResource"]
      resources = ["arn:aws:wafv2:us-east-1:${local.account}:global/webacl/${local.prefix}-*/*"]
    }
  }
  bucket_reads = [
    "s3:GetAccelerateConfiguration", "s3:GetBucketAcl", "s3:GetBucketCORS",
    "s3:GetBucketLocation", "s3:GetBucketLogging", "s3:GetBucketObjectLockConfiguration",
    "s3:GetBucketOwnershipControls", "s3:GetBucketPolicy", "s3:GetBucketPublicAccessBlock",
    "s3:GetBucketRequestPayment", "s3:GetBucketTagging", "s3:GetBucketVersioning",
    "s3:GetBucketWebsite", "s3:GetEncryptionConfiguration", "s3:GetLifecycleConfiguration",
    "s3:GetReplicationConfiguration", "s3:ListBucket", "s3:ListTagsForResource",
  ]
  # Every IAM write verb; iam:PassRole and the Get/List reads stay outside these prefixes.
  iam_write_verbs = [
    for verb in ["Add", "Attach", "Change", "Create", "Deactivate", "Delete", "Detach", "Disable",
    "Enable", "Put", "Remove", "Reset", "Resync", "Set", "Tag", "Untag", "Update", "Upload"] :
    "iam:${verb}*"
  ]
  role_reads = [
    "iam:GetRole", "iam:GetRolePolicy", "iam:ListAttachedRolePolicies",
    "iam:ListInstanceProfilesForRole", "iam:ListRolePolicies",
  ]

  promotion_policies = {
    state = [
      {
        Sid      = "StateObject"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = local.state_object
      },
      {
        Sid      = "StateLock"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${local.state_object}.tflock"
      },
      {
        Sid       = "StateList"
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = local.state_bucket
        Condition = { StringLike = { "s3:prefix" = ["cnesdata/prod/opentofu.tfstate*", "env:/*"] } }
      },
      {
        Sid      = "StateKey"
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey"]
        Resource = var.state.kms_key_arn
        Condition = {
          StringEquals = { "kms:ViaService" = "s3.${local.region}.amazonaws.com" }
          StringLike = {
            "kms:EncryptionContext:aws:s3:arn" = [local.state_bucket, "${local.state_object}*"]
          }
        }
      },
      { Sid = "EcrToken", Effect = "Allow", Action = "ecr:GetAuthorizationToken", Resource = "*" },
      {
        Sid    = "EcrCopy"
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:CompleteLayerUpload",
          "ecr:DescribeImages", "ecr:GetDownloadUrlForLayer", "ecr:InitiateLayerUpload",
          "ecr:PutImage", "ecr:UploadLayerPart",
        ]
        Resource = local.repository_arn
      },
      {
        Sid      = "DashboardList"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:ListBucketVersions"]
        Resource = local.static_bucket
      },
      {
        Sid    = "DashboardObjects"
        Effect = "Allow"
        Action = [
          "s3:GetObject", "s3:GetObjectVersion", "s3:ListMultipartUploadParts", "s3:PutObject",
        ]
        Resource = "${local.static_bucket}/*"
      },
      {
        Sid      = "DashboardInvalidation"
        Effect   = "Allow"
        Action   = ["cloudfront:CreateInvalidation", "cloudfront:GetInvalidation"]
        Resource = local.distribution_arn
      },
    ]
    plan = concat(
      [{ Sid = "PlanGlobalReads", Effect = "Allow", Action = local.global_reads, Resource = "*" }],
      [for sid, read in local.scoped_reads : {
        Sid = sid, Effect = "Allow", Action = read.actions, Resource = read.resources
      }],
    )
    apply = [
      {
        Sid      = "RegisterTaskDefinitions"
        Effect   = "Allow"
        Action   = "ecs:RegisterTaskDefinition"
        Resource = "*"
      },
      {
        Sid       = "TagRegisteredTaskDefinitions"
        Effect    = "Allow"
        Action    = "ecs:TagResource"
        Resource  = "*"
        Condition = { StringEquals = { "ecs:CreateAction" = "RegisterTaskDefinition" } }
      },
      {
        Sid    = "PassTaskRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [for key in ["processor-unit", "processor-recovery", "processor-audit",
        "processor-execution"] : local.roles[key]]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      },
      {
        Sid      = "RouteStateMachine"
        Effect   = "Allow"
        Action   = "states:UpdateStateMachine"
        Resource = local.machine_arn
      },
      {
        Sid       = "PassStateMachineRole"
        Effect    = "Allow"
        Action    = "iam:PassRole"
        Resource  = local.roles["step-functions"]
        Condition = { StringEquals = { "iam:PassedToService" = "states.amazonaws.com" } }
      },
    ]
    guard = [
      {
        Sid      = "DenyOwnIdentity"
        Effect   = "Deny"
        Action   = "iam:*"
        Resource = [local.role_arn, local.own_policies]
      },
      {
        Sid    = "DenyEvidenceBucket"
        Effect = "Deny"
        Action = "s3:*"
        Resource = [
          "arn:aws:s3:::${local.prefix}-evidence-*", "arn:aws:s3:::${local.prefix}-evidence-*/*",
        ]
      },
      {
        Sid      = "DenyIamWrites"
        Effect   = "Deny"
        Action   = local.iam_write_verbs
        Resource = "*"
      },
      {
        Sid    = "DenyRolesAnywhereWrites"
        Effect = "Deny"
        Action = [
          "rolesanywhere:Create*", "rolesanywhere:Delete*", "rolesanywhere:Disable*",
          "rolesanywhere:Enable*", "rolesanywhere:Import*", "rolesanywhere:Put*",
          "rolesanywhere:Reset*", "rolesanywhere:TagResource", "rolesanywhere:UntagResource",
          "rolesanywhere:Update*",
        ]
        Resource = "*"
      },
      {
        Sid      = "DenyRoleChaining"
        Effect   = "Deny"
        Action   = ["sts:AssumeRole", "sts:AssumeRoleWithSAML", "sts:AssumeRoleWithWebIdentity"]
        Resource = "*"
      },
    ]
  }
}
