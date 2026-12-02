resource "google_storage_bucket" "data" {
  name                        = "${var.project_id}-data"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true
}

resource "google_bigquery_dataset" "main" {
  dataset_id                 = "ucu_dataset"
  location                   = var.region
  delete_contents_on_destroy = true
}

resource "google_compute_instance" "vm" {
  name         = "ucu-vm"
  machine_type = "e2-micro"

  boot_disk {
    initialize_params {
      image = "debian-cloud/debian-12"
      size  = 10
    }
  }

  network_interface {
    network = "default"
    access_config {}
  }
}
