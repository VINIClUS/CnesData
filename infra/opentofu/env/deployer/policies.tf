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

  # Refresh reads of every env/prod resource type; the old delivery plan role proved this set
  # with a live IAM simulation, plus states:ValidateStateMachineDefinition (plan of a changed SFN).
  plan_reads = [
    "acm:DescribeCertificate", "acm:ListCertificates", "acm:ListTagsForCertificate",
    "athena:GetWorkGroup", "athena:ListTagsForResource",
    "cloudfront:DescribeFunction", "cloudfront:GetCachePolicy", "cloudfront:GetDistribution",
    "cloudfront:GetDistributionConfig", "cloudfront:GetFunction",
    "cloudfront:GetOriginAccessControl", "cloudfront:GetResponseHeadersPolicy",
    "cloudfront:ListTagsForResource",
    "cloudwatch:DescribeAlarmHistory", "cloudwatch:DescribeAlarms",
    "cloudwatch:ListTagsForResource",
    "cognito-idp:DescribeManagedLoginBranding", "cognito-idp:DescribeManagedLoginBrandingByClient",
    "cognito-idp:DescribeResourceServer", "cognito-idp:DescribeUserPool",
    "cognito-idp:DescribeUserPoolClient", "cognito-idp:DescribeUserPoolDomain",
    "cognito-idp:GetUserPoolMfaConfig", "cognito-idp:ListTagsForResource",
    "cognito-idp:ListUserPoolClients",
    "dynamodb:DescribeContinuousBackups", "dynamodb:DescribeTable", "dynamodb:DescribeTimeToLive",
    "dynamodb:ListTagsOfResource",
    "ec2:DescribeInternetGateways", "ec2:DescribeNetworkAcls", "ec2:DescribePrefixLists",
    "ec2:DescribeRouteTables", "ec2:DescribeSecurityGroupRules", "ec2:DescribeSecurityGroups",
    "ec2:DescribeSubnets", "ec2:DescribeVpcAttribute", "ec2:DescribeVpcEndpoints",
    "ec2:DescribeVpcs",
    "ecr:DescribeRepositories", "ecr:GetLifecyclePolicy", "ecr:ListTagsForResource",
    "ecs:DescribeClusters", "ecs:DescribeTaskDefinition", "ecs:ListTagsForResource",
    "events:DescribeRule", "events:ListTagsForResource",
    "lambda:GetFunction", "lambda:GetFunctionCodeSigningConfig", "lambda:GetPolicy",
    "lambda:ListVersionsByFunction",
    "logs:DescribeLogGroups", "logs:DescribeMetricFilters", "logs:ListTagsForResource",
    "scheduler:GetSchedule", "scheduler:GetScheduleGroup", "scheduler:ListTagsForResource",
    "sns:GetSubscriptionAttributes", "sns:GetTopicAttributes", "sns:ListSubscriptionsByTopic",
    "sns:ListTagsForResource",
    "states:DescribeStateMachine", "states:ListStateMachineVersions",
    "states:ListTagsForResource", "states:ValidateStateMachineDefinition",
    "wafv2:GetWebACL", "wafv2:ListTagsForResource",
  ]
  bucket_reads = [
    "s3:GetAccelerateConfiguration", "s3:GetBucketAcl", "s3:GetBucketCORS",
    "s3:GetBucketLocation", "s3:GetBucketLogging", "s3:GetBucketObjectLockConfiguration",
    "s3:GetBucketOwnershipControls", "s3:GetBucketPolicy", "s3:GetBucketPublicAccessBlock",
    "s3:GetBucketRequestPayment", "s3:GetBucketTagging", "s3:GetBucketVersioning",
    "s3:GetBucketWebsite", "s3:GetEncryptionConfiguration", "s3:GetLifecycleConfiguration",
    "s3:GetReplicationConfiguration", "s3:ListBucket",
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
        Action   = ["s3:ListBucket", "s3:ListBucketVersions"]
        Resource = local.static_bucket
      },
      {
        Sid      = "DashboardObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"]
        Resource = "${local.static_bucket}/*"
      },
      {
        Sid      = "DashboardInvalidation"
        Effect   = "Allow"
        Action   = ["cloudfront:CreateInvalidation", "cloudfront:GetInvalidation"]
        Resource = local.distribution_arn
      },
    ]
    plan = [
      { Sid = "PlanReads", Effect = "Allow", Action = local.plan_reads, Resource = "*" },
      {
        Sid      = "PlanBucketReads"
        Effect   = "Allow"
        Action   = local.bucket_reads
        Resource = "arn:aws:s3:::${local.prefix}-*"
      },
      {
        Sid      = "PlanRoleReads"
        Effect   = "Allow"
        Action   = local.role_reads
        Resource = local.product_roles
      },
    ]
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
      {
        Sid      = "ReleaseInlinePolicies"
        Effect   = "Allow"
        Action   = "iam:PutRolePolicy"
        Resource = [local.roles["step-functions"], local.roles["canary-verifier"]]
      },
      {
        Sid    = "BoundedRoles"
        Effect = "Allow"
        Action = [
          "iam:CreateRole", "iam:DeleteRolePolicy", "iam:PutRolePermissionsBoundary",
          "iam:PutRolePolicy",
        ]
        Resource  = local.product_roles
        Condition = { StringEquals = { "iam:PermissionsBoundary" = local.boundary_arn } }
      },
      {
        Sid      = "ProductRoleTags"
        Effect   = "Allow"
        Action   = ["iam:TagRole", "iam:UntagRole"]
        Resource = local.product_roles
      },
    ]
    guard = [
      {
        Sid      = "DenyOwnIdentity"
        Effect   = "Deny"
        Action   = "iam:*"
        Resource = [local.role_arn, local.own_policies, local.boundary_arn]
      },
      {
        Sid    = "DenyBoundaryEscape"
        Effect = "Deny"
        Action = [
          "iam:AttachRolePolicy", "iam:CreatePolicy", "iam:CreatePolicyVersion",
          "iam:DeletePolicy", "iam:DeletePolicyVersion", "iam:DeleteRolePermissionsBoundary",
          "iam:SetDefaultPolicyVersion", "iam:UpdateAssumeRolePolicy",
        ]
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

  boundary_statements = [
    {
      Sid      = "ProductTables"
      Effect   = "Allow"
      Action   = "dynamodb:*"
      Resource = "arn:aws:dynamodb:${local.region}:${local.account}:table/${local.prefix}-*"
    },
    {
      Sid      = "ProductBuckets"
      Effect   = "Allow"
      Action   = "s3:*"
      Resource = "arn:aws:s3:::${local.prefix}-*"
    },
    {
      Sid    = "ProductWorkflows"
      Effect = "Allow"
      Action = "states:*"
      Resource = [
        "arn:aws:states:${local.region}:${local.account}:stateMachine:${local.prefix}*",
        "arn:aws:states:${local.region}:${local.account}:execution:${local.prefix}*",
      ]
    },
    {
      Sid      = "ProductTasks"
      Effect   = "Allow"
      Action   = "ecs:RunTask"
      Resource = "arn:aws:ecs:${local.region}:${local.account}:task-definition/${local.prefix}-*"
    },
    {
      Sid    = "UnscopedRuntimeCalls"
      Effect = "Allow"
      Action = [
        "ecr:GetAuthorizationToken", "ecs:DescribeTasks", "ecs:StopTask",
        "logs:CreateLogDelivery", "logs:CreateLogStream", "logs:DeleteLogDelivery",
        "logs:DescribeLogGroups", "logs:DescribeResourcePolicies", "logs:GetLogDelivery",
        "logs:ListLogDeliveries", "logs:PutLogEvents", "logs:PutResourcePolicy",
        "logs:UpdateLogDelivery",
      ]
      Resource = "*"
    },
    {
      Sid    = "ProductImages"
      Effect = "Allow"
      Action = [
        "ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer",
      ]
      Resource = "arn:aws:ecr:${local.region}:${local.account}:repository/${local.prefix}-*"
    },
    {
      Sid    = "ProductLogGroups"
      Effect = "Allow"
      Action = "logs:CreateLogGroup"
      Resource = [
        "arn:aws:logs:${local.region}:${local.account}:log-group:/ecs/${local.prefix}-*",
        "arn:aws:logs:${local.region}:${local.account}:log-group:/aws/lambda/${local.prefix}-*",
      ]
    },
    {
      Sid      = "EcsTaskEvents"
      Effect   = "Allow"
      Action   = ["events:DescribeRule", "events:PutRule", "events:PutTargets"]
      Resource = "arn:aws:events:${local.region}:${local.account}:rule/StepFunctions*"
    },
    {
      Sid      = "ProductRolePass"
      Effect   = "Allow"
      Action   = "iam:PassRole"
      Resource = local.product_roles
    },
    {
      Sid      = "ProductWorkgroups"
      Effect   = "Allow"
      Action   = "athena:*"
      Resource = "arn:aws:athena:${local.region}:${local.account}:workgroup/${local.prefix}-*"
    },
    {
      Sid      = "ProductTopics"
      Effect   = "Allow"
      Action   = "sns:Publish"
      Resource = "arn:aws:sns:${local.region}:${local.account}:${local.prefix}-*"
    },
  ]
}
