resource "aws_ecs_cluster" "processor" {
  name = "${var.name_prefix}-processor"

  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

locals {
  release_routing = var.unit_routing == "release"
  active_unit_task_definition_arn = local.release_routing ? one([
    for mode, task in aws_ecs_task_definition.processor : task.arn if mode == "unit"
  ]) : var.processor_active_unit_task_definition_arn
  machine_enabled = (
    local.release_routing ? var.image_digest != null :
    var.processor_active_unit_task_definition_arn != null
  )
}

resource "aws_sfn_state_machine" "processor" {
  count = local.machine_enabled ? 1 : 0

  name     = var.name_prefix
  type     = "STANDARD"
  role_arn = var.step_functions_role_arn
  definition = templatefile("${path.module}/state_machine.asl.json", {
    cluster_arn         = aws_ecs_cluster.processor.arn
    task_definition_arn = local.active_unit_task_definition_arn
    public_subnet_ids   = jsonencode(sort(distinct(var.public_subnet_ids)))
    security_group_id   = var.security_group_id
  })
}

locals {
  ecs_arn_prefix = trimsuffix(
    aws_ecs_cluster.processor.arn, ":cluster/${var.name_prefix}-processor",
  )
  run_task_enabled = (
    var.image_digest != null || length(var.processor_retained_unit_task_definition_arns) > 0
  )
  # Both routings grant the whole unit family: old revisions survive (skip_destroy), so executions
  # started before a machine update drain, and a release never rewrites this IAM policy.
  run_task_resources = [
    "${local.ecs_arn_prefix}:task-definition/${var.name_prefix}-processor-unit:*",
  ]
}

resource "aws_iam_role_policy" "step_functions_ecs" {
  count = var.enable_step_functions_iam ? 1 : 0

  name = "${var.name_prefix}-step-functions-ecs"
  role = var.step_functions_role_id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [{
        Effect   = "Allow"
        Action   = ["ecs:DescribeTasks", "ecs:StopTask"]
        Resource = "*"
      }],
      [for resources in [local.run_task_resources] : {
        Effect   = "Allow"
        Action   = "ecs:RunTask"
        Resource = resources
      } if local.run_task_enabled],
    )
  })
}
