variable "bucket_name"{
    description = "Name of the bucket"
    type = string
}

variable "enable_versioning" {
    description = "Enable or disable s3 versioining"
    type = bool
    default = false
}

variable "force_destroy" {
    description = "Allow deletion of empty bucket"
    type = bool
    default = false
}