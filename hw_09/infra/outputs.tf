output "mlflow_tracking_uri" {
  value = module.mlflow-server.mlflow_tracking_uri
}

output "network_id" {
  value = module.network.network_id
}

output "subnet_id" {
  value = module.network.subnet_id
}

output "model_bucket" {
  value = module.storage.bucket
}
