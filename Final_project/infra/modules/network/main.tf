# Network ресурсы
resource "yandex_vpc_network" "network" {
  name = var.network_name
}

resource "yandex_vpc_subnet" "subnet" {
  name           = var.subnet_name
  zone           = var.provider_config.zone
  network_id     = yandex_vpc_network.network.id
  v4_cidr_blocks = [var.subnet_range]
  route_table_id = yandex_vpc_route_table.route_table.id
}

resource "yandex_vpc_gateway" "nat_gateway" {
  name = var.nat_gateway_name
  shared_egress_gateway {}
}

resource "yandex_vpc_route_table" "route_table" {
  name       = var.route_table_name
  network_id = yandex_vpc_network.network.id

  static_route {
    destination_prefix = "0.0.0.0/0"
    gateway_id         = yandex_vpc_gateway.nat_gateway.id
  }
}

resource "yandex_vpc_security_group" "security_group" {
  name        = var.security_group_name
  description = "Security group for Dataproc cluster"
  network_id  = yandex_vpc_network.network.id

  ingress {
    protocol       = "ANY"
    description    = "Internal subnet traffic"
    v4_cidr_blocks = [var.subnet_range]
  }

  dynamic "ingress" {
    for_each = length(var.admin_cidrs) == 0 ? [] : [var.admin_cidrs]
    content {
      protocol       = "TCP"
      description    = "SSH for Terraform bootstrap"
      port           = 22
      v4_cidr_blocks = ingress.value
    }
  }

  egress {
    protocol       = "ANY"
    description    = "Outbound traffic"
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
}
