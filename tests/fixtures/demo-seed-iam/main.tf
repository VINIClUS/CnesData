terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.54.0"
    }
  }
}
provider "aws" {
  region = "us-east-2"
}
variable "name_prefix" {
  type = any
}
variable "account_id" {
  type = any
}
variable "repository_arn" {
  type = any
}
variable "log_group_arn" {
  type = any
}
variable "state_machine_arn" {
  type = any
}
variable "runtime_grants" {
  type = any
}
variable "demo_seed" {
  type    = any
  default = null
}
module "subject" {
  source            = "../../../infra/opentofu/modules/runtime-iam"
  name_prefix       = var.name_prefix
  account_id        = var.account_id
  repository_arn    = var.repository_arn
  log_group_arn     = var.log_group_arn
  state_machine_arn = var.state_machine_arn
  runtime_grants    = var.runtime_grants
  demo_seed         = var.demo_seed
}
output "demo_seed_iam_contract" {
  value = module.subject.demo_seed_iam_contract
}
