output "service_account_id" {
  value       = yandex_iam_service_account.sa.id
  description = "ID of the created service account"
}

output "airflow_service_account_id" {
  value       = yandex_iam_service_account.sa.id
  description = "Service account ID after the required Airflow roles are granted"

  depends_on = [
    yandex_resourcemanager_folder_iam_member.sa_roles["managed-airflow.integrationProvider"],
    yandex_resourcemanager_folder_iam_member.sa_roles["monium.logs.writer"],
  ]
}

output "static_key_id" {
  value       = yandex_iam_service_account_static_access_key.sa_static_key.id
  description = "ID of the static access key"
}

output "sa_key_file_path" {
  value       = local_file.sa_static_key_file.filename
  description = "Path to the file containing the service account static key"
}

output "access_key" {
  value       = yandex_iam_service_account_static_access_key.sa_static_key.access_key
  description = "Access key of the static access"

  # The bucket uses this key to create itself, which requires the folder role.
  depends_on = [yandex_resourcemanager_folder_iam_member.sa_roles["storage.admin"]]
}

output "secret_key" {
  value       = yandex_iam_service_account_static_access_key.sa_static_key.secret_key
  description = "Secret key of the static access"
}

output "public_key" {
  value       = yandex_iam_service_account_key.sa_auth_key.public_key
  description = "ID of the authorized key"
}

output "auth_key_id" {
  value = yandex_iam_service_account_key.sa_auth_key.id
}

output "auth_key_created_at" {
  value = yandex_iam_service_account_key.sa_auth_key.created_at
}

output "private_key" {
  value = regex("-----BEGIN PRIVATE KEY-----[\\s\\S]*$", yandex_iam_service_account_key.sa_auth_key.private_key)
  sensitive = true
}
