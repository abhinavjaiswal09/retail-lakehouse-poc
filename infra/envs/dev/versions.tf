terraform {
    backend "s3" {
        bucket = "nsr-tfstate-008673238844"
        key = "dev/terraform.tfstate"
        region = "ap-south-1"
        profile = "default"
        use_lockfile = true
    }
}