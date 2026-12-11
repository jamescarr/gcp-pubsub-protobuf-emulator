variable "project" {
  description = "GCP project id. On floci-gcp any id works; the demo uses orders-demo."
  type        = string
}

variable "emulator_endpoint" {
  description = "Base URL of floci-gcp, such as http://localhost:4588. null means real GCP."
  type        = string
  default     = null
}

variable "firestore_location" {
  description = "Firestore location for the tracker database. Real GCP only; the emulator has an implicit database."
  type        = string
  default     = "nam5"
}
