locals {
  commands = {
    unit     = []
    recovery = ["recover-once"]
    audit    = ["dispatch-outbox-once"]
  }
}

resource "aws_ecs_task_definition" "processor" {
  for_each = var.image_digest == null ? toset([]) : toset(keys(local.commands))

  family                   = "${var.name_prefix}-processor-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = var.execution_role_arn
  task_role_arn            = var.task_role_arns[each.key]
  skip_destroy             = true
  track_latest             = false

  runtime_platform {
    cpu_architecture        = "X86_64"
    operating_system_family = "LINUX"
  }

  container_definitions = jsonencode([{
    name    = "processor"
    image   = "${var.repository_uri}@${var.image_digest}"
    command = local.commands[each.key]
  }])
}
