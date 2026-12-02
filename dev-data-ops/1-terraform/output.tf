output "bucket_name" {
  value = google_storage_bucket.data.name
}

output "dataset_id" {
  value = google_bigquery_dataset.main.dataset_id
}

output "vm_external_ip" {
  value = google_compute_instance.vm.network_interface[0].access_config[0].nat_ip
}
