variable "instance_type" {
  description = "ec2 instance type variable"
  type        = string
  default     = "m7i.xlarge"
}

variable "spot_nodes" {
  description = "Số máy thuê spot, tính từ control plane (rẻ hơn on-demand khoảng 60%, AWS có thể thu hồi máy bất cứ lúc nào)"
  type        = number
  default     = 0
}

variable "lake_bucket_prefix" {
  description = "data lake bucket"
  type        = string
  default     = "fraud-lake-"
}
