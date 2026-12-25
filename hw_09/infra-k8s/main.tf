terraform {
  required_version = ">= 1.3"
  required_providers {
    yandex = { source = "yandex-cloud/yandex" }
  }
}
variable "folder_id" { type = string }
variable "subnet_id" { type = string }
variable "network_id" { type = string }
variable "zone" {
  type    = string
  default = "ru-central1-a"
}
provider "yandex" {
  folder_id = var.folder_id
  zone      = var.zone
}
resource "yandex_iam_service_account" "k8s" { name = "hw09-k8s" }
resource "yandex_resourcemanager_folder_iam_member" "roles" {
  for_each  = toset(["k8s.clusters.agent", "vpc.publicAdmin", "container-registry.images.puller", "load-balancer.admin"])
  folder_id = var.folder_id
  role      = each.value
  member    = "serviceAccount:${yandex_iam_service_account.k8s.id}"
}
resource "yandex_kubernetes_cluster" "api" {
  name                    = "hw09-api"
  network_id              = var.network_id
  service_account_id      = yandex_iam_service_account.k8s.id
  node_service_account_id = yandex_iam_service_account.k8s.id
  master {
    public_ip = true
    zonal {
      zone      = var.zone
      subnet_id = var.subnet_id
    }
  }
  depends_on = [yandex_resourcemanager_folder_iam_member.roles]
}
resource "yandex_kubernetes_node_group" "workers" {
  cluster_id = yandex_kubernetes_cluster.api.id
  name       = "hw09-workers"
  instance_template {
    platform_id = "standard-v3"
    resources {
      cores  = 2
      memory = 8
    }
    boot_disk {
      type = "network-hdd"
      size = 40
    }
    network_interface {
      subnet_ids = [var.subnet_id]
      nat        = true
    }
  }
  scale_policy {
    fixed_scale { size = 3 }
  }
  allocation_policy {
    location { zone = var.zone }
  }
}
output "cluster_id" { value = yandex_kubernetes_cluster.api.id }
