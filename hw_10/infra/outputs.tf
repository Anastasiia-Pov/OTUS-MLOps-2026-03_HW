output "cluster_id" {
  value = yandex_kubernetes_cluster.api.id
}

output "registry_id" {
  value = yandex_container_registry.api.id
}

output "registry_url" {
  value = "cr.yandex/${yandex_container_registry.api.id}/fraud-api"
}

output "node_group_id" {
  value = yandex_kubernetes_node_group.api.id
}

output "bucket_name" {
  description = "Private Object Storage bucket for HW10 data"
  value       = yandex_storage_bucket.data.bucket
}
