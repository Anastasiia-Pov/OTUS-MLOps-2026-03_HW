output "cluster_id" {
  description = "ID of the Kafka cluster"
  value       = yandex_mdb_kafka_cluster.kafka.id
}

output "broker_fqdns" {
  description = "FQDNs of Kafka broker hosts"
  value = [
    for host in yandex_mdb_kafka_cluster.kafka.host :
    host.name if host.role == "KAFKA"
  ]
}

output "bootstrap_servers_ssl" {
  description = "Kafka bootstrap servers using SASL_SSL"
  value = [
    for host in yandex_mdb_kafka_cluster.kafka.host :
    "${host.name}:9091" if host.role == "KAFKA"
  ]
}

output "bootstrap_servers_plaintext" {
  description = "Kafka bootstrap servers using SASL_PLAINTEXT"
  value = [
    for host in yandex_mdb_kafka_cluster.kafka.host :
    "${host.name}:9092" if host.role == "KAFKA"
  ]
}

output "username" {
  description = "Kafka username"
  value       = yandex_mdb_kafka_user.user_events.name
}

output "events_topic" {
  description = "Events topic name"
  value       = yandex_mdb_kafka_topic.events.name
}

output "input_topic" {
  description = "Transactions input topic name"
  value       = yandex_mdb_kafka_topic.input.name
}

output "output_topic" {
  description = "Predictions output topic name"
  value       = yandex_mdb_kafka_topic.output.name
}