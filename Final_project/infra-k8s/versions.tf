terraform {
  required_version = ">= 1.5.0"
  required_providers {
    yandex = {
      source  = "yandex-cloud/yandex"
      version = "~> 0.272.0"
    }
  }
}

# Uses YC_TOKEN / YC_SERVICE_ACCOUNT_KEY_FILE from the environment.
provider "yandex" {
  cloud_id  = var.cloud_id
  folder_id = var.folder_id
  zone      = var.zone
}
