variable "image_digest" {
  description = "Processor image digest supplied by the production root."
  type        = string
  nullable    = true
}

variable "name_prefix" {
  description = "Product namespace for processor task families."
  type        = string
  nullable    = false
}

variable "repository_uri" {
  description = "Own private processor repository URI."
  type        = string
  nullable    = false
}

variable "task_role_arns" {
  description = "Existing task role ARNs keyed by processor mode."
  type        = map(string)
  nullable    = false
}

variable "execution_role_arn" {
  description = "Shared execution role ARN for processor tasks."
  type        = string
  nullable    = false
}
