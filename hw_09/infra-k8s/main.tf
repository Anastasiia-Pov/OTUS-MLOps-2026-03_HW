resource "yandex_vpc_network" "api" {
  name = var.name
}

resource "yandex_vpc_subnet" "api" {
  name           = var.name
  zone           = var.zone
  network_id     = yandex_vpc_network.api.id
  v4_cidr_blocks = ["10.90.0.0/24"]
}

resource "yandex_vpc_security_group" "api" {
  name       = var.name
  network_id = yandex_vpc_network.api.id

  egress {
    protocol       = "ANY"
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
  ingress {
    description       = "Master and worker communication"
    protocol          = "ANY"
    predefined_target = "self_security_group"
  }
  ingress {
    description    = "Pod and service networks"
    protocol       = "ANY"
    v4_cidr_blocks = ["10.91.0.0/16", "10.92.0.0/16"]
  }
  ingress {
    description       = "Yandex load balancer health checks"
    protocol          = "TCP"
    predefined_target = "loadbalancer_healthchecks"
    from_port         = 0
    to_port           = 65535
  }
  ingress {
    description    = "Public service NodePorts behind the load balancer"
    protocol       = "TCP"
    v4_cidr_blocks = ["0.0.0.0/0"]
    from_port      = 30000
    to_port        = 32767
  }
  dynamic "ingress" {
    for_each = toset([443, 6443])
    content {
      description    = "Kubernetes API for administrators"
      protocol       = "TCP"
      port           = ingress.value
      v4_cidr_blocks = var.admin_cidrs
    }
  }
}

resource "yandex_iam_service_account" "cluster" {
  name = "${var.name}-cluster"
}

resource "yandex_iam_service_account" "nodes" {
  name = "${var.name}-nodes"
}

resource "yandex_resourcemanager_folder_iam_member" "cluster" {
  for_each  = toset(["k8s.clusters.agent", "vpc.publicAdmin", "load-balancer.admin"])
  folder_id = var.folder_id
  role      = each.value
  member    = "serviceAccount:${yandex_iam_service_account.cluster.id}"
}

resource "yandex_resourcemanager_folder_iam_member" "nodes" {
  for_each  = toset(["container-registry.images.puller", "logging.writer", "monitoring.editor"])
  folder_id = var.folder_id
  role      = each.value
  member    = "serviceAccount:${yandex_iam_service_account.nodes.id}"
}

resource "yandex_container_registry" "api" {
  name      = "${var.name}-registry"
  folder_id = var.folder_id
}

resource "yandex_kubernetes_cluster" "api" {
  name                    = var.name
  network_id              = yandex_vpc_network.api.id
  service_account_id      = yandex_iam_service_account.cluster.id
  node_service_account_id = yandex_iam_service_account.nodes.id
  cluster_ipv4_ranges     = ["10.91.0.0/16"]
  service_ipv4_range      = "10.92.0.0/16"
  release_channel         = "STABLE"

  master {
    version            = var.kubernetes_version
    public_ip          = true
    security_group_ids = [yandex_vpc_security_group.api.id]
    zonal {
      zone      = var.zone
      subnet_id = yandex_vpc_subnet.api.id
    }
  }

  depends_on = [
    yandex_resourcemanager_folder_iam_member.cluster,
    yandex_resourcemanager_folder_iam_member.nodes,
  ]
}

resource "yandex_kubernetes_node_group" "api" {
  cluster_id = yandex_kubernetes_cluster.api.id
  name       = "${var.name}-workers"
  version    = var.kubernetes_version

  instance_template {
    platform_id = "standard-v3"
    resources {
      cores  = 2
      memory = 8
    }
    boot_disk {
      type = "network-ssd"
      size = 64
    }
    network_interface {
      nat                = true
      subnet_ids         = [yandex_vpc_subnet.api.id]
      security_group_ids = [yandex_vpc_security_group.api.id]
    }
    container_runtime {
      type = "containerd"
    }
  }
  scale_policy {
    fixed_scale {
      size = 3
    }
  }
  allocation_policy {
    location {
      zone = var.zone
    }
  }
  maintenance_policy {
    auto_upgrade = true
    auto_repair  = true
  }
}
