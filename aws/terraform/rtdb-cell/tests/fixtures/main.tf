terraform {
  required_providers {
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.7"
    }
  }
}

data "archive_file" "issuer" {
  type                    = "zip"
  source_content          = "#!/bin/sh\nexit 0\n"
  source_content_filename = "bootstrap"
  output_path             = ".terraform/issuer-test.zip"
}

output "filename" {
  value = data.archive_file.issuer.output_path
}
