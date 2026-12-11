# Khối cấu hình cho Terraform
terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws" # Viết ngắn của registry.terraform.io/hashicorp/aws. Là provider từ Terraform Registry.
      version = "~>6.0"         # Cấu hình hiện tại hỗ trợ bất kì phiên bản aws provider nào lớn hơn bản 6.0 nhỏ hơn 7.0.
    }
    random = {
      source  = "hashicorp/random"
      version = "~>3.9"
    }
  }
  required_version = ">= 1.3" # Cấu hình hiện tại hỗ trợ bất kì phiên bản Terraform nào lớn hơn hoặc bằng bản 1.3.
}