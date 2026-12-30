variable "provider_config" {
  description = "Yandex Cloud configuration"
  type = object({
    zone      = string
    folder_id = string
    token     = string
    cloud_id  = string
  })
}

variable "kafka_name" {
  description = "Name of Kafka cluster"
  type        = string
  default     = "ml_kafka"
}

variable "network_id" {
  description = "ID of the network"
  type        = string
}

variable "disk_type_id" {
  description = "Disk type ID for PostgreSQL hosts"
  type        = string
  default     = "network-ssd"
}

variable "resource_preset_id" {
  description = "Resource preset ID for PostgreSQL hosts"
  type        = string
  default     = "s2.micro" # Минимальный размер
}

variable "disk_size" {
  description = "Disk size in GB"
  type        = number
  default     = 32 # Минимальный размер
}

variable "brokers_count" {
  description = "Number of active brokers"
  type        = number
  default     = 1
}

variable "subnet_id" {
  description = "ID of the subnet"
  type        = string
}

variable "user_events_name" {
  description = "ID of the subnet"
  type        = string
  default     = "user-events"
}

variable "user_events_password" {
  description = "ID of the subnet"
  type        = string
  sensitive   = true
}

variable "security_group_id" {
  description = "ID of the security group"
  type        = string
}