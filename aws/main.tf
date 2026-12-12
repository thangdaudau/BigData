# Khối cấu hình aws provider
provider "aws" {
  region = "ap-southeast-1" # Ở Singapore
}

/*
Tìm nạp tài nguyên (fetch resource), ở đây là các AMI (Amazon Machine Images)
aws cli để xem cái khối này kéo cái gì (chắc vậy): 
  aws ec2 describe-images --owners 099720109477 --max-items 1 --filters  "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"
*/
data "aws_ami" "ubuntu" {
  most_recent = true

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }

  owners = ["099720109477"] # Canonical (nhà phát triển Ubuntu)
}

/*
Tạo một cái iam role toàn quyền
*/
# trust policy cho ec2
data "aws_iam_policy_document" "iam_trust_policy_doc" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}
# permission policy toàn quyền
data "aws_iam_policy_document" "iam_action_permission_policy_doc" {
  statement {
    actions   = ["*"]
    resources = ["*"]
    effect    = "Allow"
  }
}
resource "aws_iam_policy" "super_iam_policy" {
  name   = "super-iam-policy"
  policy = data.aws_iam_policy_document.iam_action_permission_policy_doc.json
}

# Tạo role (trust)
resource "aws_iam_role" "super_iam_role" {
  name               = "super-iam-role"
  assume_role_policy = data.aws_iam_policy_document.iam_trust_policy_doc.json
}
# Gắn policy cho role
resource "aws_iam_role_policy_attachment" "super_iam_role_spolicy_attachment" {
  role       = aws_iam_role.super_iam_role.id
  policy_arn = aws_iam_policy.super_iam_policy.arn
}

# Tạo iam profile
resource "aws_iam_instance_profile" "super_iam_profile" {
  name = "super-iam-profile"
  role = aws_iam_role.super_iam_role.name
}

# Tìm nạp cái default vpc (virtual private cloud), bọn máy sẽ ở chung trong cái vpc này, nói chuyện thông qua private ip
data "aws_vpc" "vpc_default" {
  default = true
}

# Tìm nạp cái default subnet của cái default vpc trên
data "aws_subnet" "default_subnet_a" {
  default_for_az    = true
  availability_zone = "ap-southeast-1a"
}

/*
Cấu hình security group (luật network cho cluster)
*/

# Tạo security group
resource "aws_security_group" "security_group" {
  name   = "k3s-cluster"
  vpc_id = data.aws_vpc.vpc_default.id
}

# Luật đi vào, cụ thể là luật nội bộ cluster, cho phép nói giao tiếp thả ga (referenced, -1)
resource "aws_vpc_security_group_ingress_rule" "cluster_ingress_rule_all" {
  security_group_id            = aws_security_group.security_group.id # Áp dụng cho security group nào, ở đây là security group trên
  referenced_security_group_id = aws_security_group.security_group.id # Áp dụng cho nguồn từ đâu vào, ở đây là nội bộ security group trên
  ip_protocol                  = "-1"
}

# Luật ra ngoài, ra đâu cũng được
resource "aws_vpc_security_group_egress_rule" "cluster_egree_rule_all" {
  security_group_id = aws_security_group.security_group.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

/*
https://registry.terraform.io/providers/hashicorp/aws/latest/docs/resources/instance
Cấu hình 4 VPS (các máy EC2)
*/

resource "random_password" "k3s_token" {
  length  = 64
  special = false # không ký tự đặc biệt để bash không nhận diện nhầm
}

resource "aws_instance" "control_plane_node" {
  ami = data.aws_ami.ubuntu.id

  instance_type = var.instance_type

  # Máy thứ nhất trong var.spot_nodes máy spot
  dynamic "instance_market_options" {
    for_each = var.spot_nodes >= 1 ? [1] : []
    content {
      market_type = "spot"
    }
  }

  # Tương ứng root volume trên aws console, tài liệu: https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/block-device-mapping-concepts.html
  root_block_device {
    volume_type = "gp3"
    volume_size = 100
  }

  # Cấu hình mạng
  vpc_security_group_ids = [aws_security_group.security_group.id]
  subnet_id              = data.aws_subnet.default_subnet_a.id

  # Cấu hình iam (cho SSM, S3)
  iam_instance_profile = aws_iam_instance_profile.super_iam_profile.name

  lifecycle {
    ignore_changes = [ami]
  }

  # Cài k3s quản lý kubernetes
  user_data = <<-EOF
    #!/bin/bash
    curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION=v1.34.1+k3s1 K3S_TOKEN=${random_password.k3s_token.result} sh -s - server
  EOF

  tags = {
    Name = "control plane"
  }
}

resource "aws_instance" "worker_nodes" {
  depends_on = [aws_instance.control_plane_node]
  count      = 3
  ami        = data.aws_ami.ubuntu.id

  instance_type = var.instance_type

  # Worker thứ i là máy thứ i + 2 trong số var.spot_nodes máy spot
  dynamic "instance_market_options" {
    for_each = count.index + 2 <= var.spot_nodes ? [1] : []
    content {
      market_type = "spot"
    }
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = 100
  }

  # Cấu hình mạng
  vpc_security_group_ids = [aws_security_group.security_group.id]
  subnet_id              = data.aws_subnet.default_subnet_a.id

  # Cấu hình iam
  iam_instance_profile = aws_iam_instance_profile.super_iam_profile.name

  lifecycle {
    ignore_changes = [ami]
  }

  user_data = <<-EOF
    #!/bin/bash
    curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="v1.34.1+k3s1"\
                                  K3S_URL=https://${aws_instance.control_plane_node.private_ip}:6443\
                                  K3S_TOKEN=${random_password.k3s_token.result} sh -
  EOF
}

/*
Hai máy phát: hệ thống thẻ A và B, ngoài cụm k3s, ghi thẳng vào Kafka qua listener nodeport
(kubernetes/kafka/kafka.yaml)
*/

data "aws_region" "current" {}

resource "aws_security_group" "replay_security_group" {
  name   = "replay"
  vpc_id = data.aws_vpc.vpc_default.id
}

# Máy phát cần ra internet (uv, GitHub) và tới S3
resource "aws_vpc_security_group_egress_rule" "replay_egress_rule_all" {
  security_group_id = aws_security_group.replay_security_group.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

# Cụm chỉ mở cổng Kafka ngoài cụm cho máy phát: 3 broker và bootstrap
resource "aws_vpc_security_group_ingress_rule" "cluster_ingress_rule_kafka_brokers" {
  security_group_id            = aws_security_group.security_group.id
  referenced_security_group_id = aws_security_group.replay_security_group.id
  ip_protocol                  = "tcp"
  from_port                    = 32000
  to_port                      = 32002
}

resource "aws_vpc_security_group_ingress_rule" "cluster_ingress_rule_kafka_bootstrap" {
  security_group_id            = aws_security_group.security_group.id
  referenced_security_group_id = aws_security_group.replay_security_group.id
  ip_protocol                  = "tcp"
  from_port                    = 32100
  to_port                      = 32100
}

resource "aws_instance" "replay_nodes" {
  for_each = toset(["A", "B"])
  ami      = data.aws_ami.ubuntu.id

  instance_type = var.replay_instance_type

  # Bị AWS thu hồi thì máy dừng, ổ giữ file tiến độ; có chỗ trống lại thì máy chạy tiếp
  instance_market_options {
    market_type = "spot"
    spot_options {
      spot_instance_type             = "persistent"
      instance_interruption_behavior = "stop"
    }
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = 20
  }

  vpc_security_group_ids = [aws_security_group.replay_security_group.id]
  subnet_id              = data.aws_subnet.default_subnet_a.id

  # SSM và đọc dữ liệu phát lại trên S3
  iam_instance_profile = aws_iam_instance_profile.super_iam_profile.name

  lifecycle {
    ignore_changes = [ami]
  }

  # Đổi số ngày, ngày đầu, mẫu hay α thì tạo lại máy và phát lại từ đầu
  user_data_replace_on_change = true
  user_data = templatefile("${path.module}/replay.sh.tftpl", {
    source    = each.key
    region    = data.aws_region.current.region
    git_ref   = var.replay_git_ref
    bucket    = aws_s3_bucket.lake_bucket.bucket
    alpha     = var.replay_alpha
    days      = var.replay_days
    first_day = var.replay_first_day
    sample    = var.replay_sample
    # Cổng bootstrap trên mọi máy của cụm (NodePort mở trên mọi máy)
    bootstrap = join(",", [
      for ip in concat([aws_instance.control_plane_node.private_ip], aws_instance.worker_nodes[*].private_ip) :
      "${ip}:32100"
    ])
  })

  tags = {
    Name = "replay ${each.key}"
  }
}

# Elastic ip cho control plane
# resource "aws_eip" "control_plane_node_eip" {
#   instance = aws_instance.control_plane_node.id
#   domain = "vpc"
# }


/*
Cấu hình S3
*/
data "aws_caller_identity" "current" {}

resource "aws_s3_bucket" "lake_bucket" {
  bucket = format("%s%s", var.lake_bucket_prefix, data.aws_caller_identity.current.account_id)
}
