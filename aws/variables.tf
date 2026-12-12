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

variable "replay_instance_type" {
  description = "Loại máy của hai máy phát (hệ thống thẻ A, B), thuê theo giá spot"
  type        = string
  default     = "c7i.large"
}

variable "replay_days" {
  description = "Số ngày mô phỏng máy phát phát lại, tính từ ngày 0"
  type        = number
  default     = 183
}

variable "replay_first_day" {
  description = "Ngày bắt đầu phát; các ngày trước đó nạp sẵn bằng jobs/preload.py"
  type        = number
  default     = 0
}

variable "replay_sample" {
  description = "Tỷ lệ khách được phát (1 là toàn bộ)"
  type        = number
  default     = 1
}

variable "replay_alpha" {
  description = "Hệ số nén thời gian, phải bằng REPLAY_ALPHA trong kubernetes/apps/kustomization.yaml"
  type        = number
  default     = 382
}

variable "replay_git_ref" {
  description = "Nhánh hoặc tag của repo mà máy phát cài"
  type        = string
  default     = "main"
}
