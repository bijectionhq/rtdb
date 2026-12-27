terraform {
  required_version = ">= 1.9.0"
  required_providers {
    aws = {
      source                = "hashicorp/aws"
      version               = ">= 6.56, < 7.0"
      configuration_aliases = [aws.replica, aws.member_1, aws.member_2, aws.member_3, aws.member_4]
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.5.1, < 4.0"
    }
  }
}
