# output "external_ip_address_vm_1" {
#   value = module.compute.external_ip_address
# }
output "kafka_bootstrap_servers_ssl" {
  description = "Private Kafka SASL_SSL bootstrap servers"
  value       = module.kafka.bootstrap_servers_ssl
}

output "kafka_username" {
  value = module.kafka.username
}

output "kafka_topics" {
  value = { input = module.kafka.input_topic, output = module.kafka.output_topic }
}

output "bucket_name" {
  value = module.storage.bucket
}

output "mlflow_tracking_uri" {
  value = module.mlflow-server.mlflow_tracking_uri
}
