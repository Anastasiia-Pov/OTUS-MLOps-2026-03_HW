resource "yandex_storage_bucket" "data" {
  folder_id     = var.folder_id
  bucket_prefix = "${var.name}-data-"
  force_destroy = false

  anonymous_access_flags {
    read        = false
    list        = false
    config_read = false
  }
}
