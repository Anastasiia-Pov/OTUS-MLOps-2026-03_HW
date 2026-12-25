# modules/apache-kafka/main.tf
resource "yandex_mdb_kafka_user" "user_events" {
  cluster_id = yandex_mdb_kafka_cluster.kafka.id
  name       = var.user_events_name
  password   = var.user_events_password
  permission {
    topic_name = "events"
    role       = "ACCESS_ROLE_CONSUMER"
  }
  permission {
    topic_name = "events"
    role       = "ACCESS_ROLE_PRODUCER"
  }
  # Python Producer
  permission {
    topic_name = yandex_mdb_kafka_topic.input.name
    role       = "ACCESS_ROLE_PRODUCER"
  }
  # Spark читает транзакции
  permission {
    topic_name = yandex_mdb_kafka_topic.input.name
    role       = "ACCESS_ROLE_CONSUMER"
  }
  permission {
    topic_name = yandex_mdb_kafka_topic.output.name
    role       = "ACCESS_ROLE_CONSUMER"
  }
  # Spark записывает предсказания
  permission {
    topic_name = yandex_mdb_kafka_topic.output.name
    role       = "ACCESS_ROLE_PRODUCER"
  }
}

resource "yandex_mdb_kafka_topic" "events" {
  cluster_id         = yandex_mdb_kafka_cluster.kafka.id
  name               = "events"
  partitions         = 4
  replication_factor = 1
}

resource "yandex_mdb_kafka_cluster" "kafka" {
  name               = var.kafka_name
  environment        = "PRODUCTION"
  network_id         = var.network_id
  subnet_ids         = [var.subnet_id]
  security_group_ids = [var.security_group_id]

  config {
    version          = "3.9"
    brokers_count    = var.brokers_count
    zones            = [var.provider_config.zone]
    assign_public_ip = false

    kafka {
      resources {
        resource_preset_id = var.resource_preset_id
        disk_type_id       = var.disk_type_id
        disk_size          = var.disk_size
      }
    }
  }
}

# Python Producer записывает сюда транзакции
resource "yandex_mdb_kafka_topic" "input" {
  cluster_id         = yandex_mdb_kafka_cluster.kafka.id
  name               = "transactions-input"
  partitions         = 3
  replication_factor = 1
}

# Spark записывает сюда результаты работы модели
resource "yandex_mdb_kafka_topic" "output" {
  cluster_id         = yandex_mdb_kafka_cluster.kafka.id
  name               = "predictions-output"
  partitions         = 3
  replication_factor = 1
}