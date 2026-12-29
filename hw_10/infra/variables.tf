variable "cloud_id" {
  type        = string
  description = "Yandex Cloud ID"
}

variable "folder_id" {
  type        = string
  description = "Folder for the homework 10 resources"
}

variable "zone" {
  type    = string
  default = "ru-central1-a"
}

variable "name" {
  type    = string
  default = "hw10-fraud"
}

variable "kubernetes_version" {
  type        = string
  default     = null
  description = "null selects a currently supported default; optionally pin a version from yc managed-kubernetes list-versions"
}

variable "admin_cidrs" {
  type        = list(string)
  description = "IPv4 CIDRs allowed to reach the Kubernetes API, including any CI deploy runner"
  validation {
    condition     = length(var.admin_cidrs) > 0 && alltrue([for cidr in var.admin_cidrs : can(cidrnetmask(cidr))])
    error_message = "Provide at least one valid IPv4 CIDR."
  }
}
