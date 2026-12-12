# Infrastructure as code

Sử dụng [Terraform](https://registry.terraform.io/providers/hashicorp/aws/latest/docs) để triển khai hạ tầng trên đám mây [AWS](https://docs.aws.amazon.com/).

## Terraform

Ngôn ngữ cấu hình ([Configuration Language](https://developer.hashicorp.com/terraform/language)) của Terraform là dạng khai báo (declarative). Nó mô tả trạng thái cuối cùng của hạ tầng. [^1]

Các Terraform plugin (dạng binary) được gọi là các provider, các provider cho phép Terraform làm việc với các hạ tầng đám mây và dịch vụ khác thông qua API của họ (trong đồ án này sẽ sử dụng AWS Provider, làm việc với hạ tầng đám mây AWS (EC2, S3), thông qua API của AWS). [^2]

[Terraform Registry](https://registry.terraform.io/) là nơi mà có thể dùng để tìm các provider và các module (là các cái bộ cấu hình có thể tái sử dụng).

Để triển khai hạ tầng bằng Terraform:[^1]

- Scope: Xác định cơ sở hạ tầng cho dự án.
- Author: Viết cấu hình cho hạ tầng.
- Initialize (`terraform init`): Cài đặt các plugin mà Terraform cần để quản lý hạ tầng.
- Plan (`terraform plan`): So cấu hình với tệp trạng thái và hạ tầng thật, in ra danh sách tài nguyên sẽ tạo, sửa, xóa. Bước này chưa thay đổi gì.
- Apply (`terraform apply`): In lại danh sách của Plan, hỏi xác nhận, thực hiện danh sách đó rồi ghi kết quả vào tệp trạng thái.

Terraform theo dõi hạ tầng thật bằng một cái tệp trạng thái (state file), tệp này đóng vai trò là nguồn của chân lý (source of truth) cho môi trường, tức bộ hạ tầng mà thư mục cấu hình này quản lý (ở đây: các tài nguyên trong tài khoản AWS, vùng Singapore). Terraform sẽ sử dụng cái tệp trạng thái này để xác định những thay đổi tới hạ tầng để khớp với cấu hình (Author) trên. [^1]

Tệp trạng thái `terraform.tfstate` nằm ngay trong `aws/`, không đưa vào git vì chứa token k3s ở dạng rõ.

### Ngôn ngữ cấu hình của Terraform

Cú pháp trông như thế này:

```hcl
resource "aws_vpc" "main" {
  cidr_block = var.base_cidr_block
}

<BLOCK TYPE> "<BLOCK LABEL>" "<BLOCK LABEL>" {
  # Block body
  <IDENTIFIER> = <EXPRESSION> # Argument
}
```

Các loại khối cấu hình (Blocks):

- `terraform {}`: khối cấu hình bản thân Terraform.[^2]
- `provider "name" {}`: khối cấu hình provider.[^2]
- `data "data_source_type" "name" {}`: khối cấu hình truy vấn, dùng để truy vấn tới provider để fetch (tìm nạp) các tài nguyên (resources) ví dụ như AMI (Amazon Machine Images).[^2]
- `resource "resource_type" "name" {}`: khối cấu hình tài nguyên (EC2, S3, ...).[^2]
- `variable "name" {}`:  khối cấu hình biến, khai báo các biến mà có thể thay đổi mà đéo cần đụng vào các tệp cấu hình (mà thông qua cli, env, ...), đặc biệt là sử dụng cho modules (khối `module` truyền giá trị vào các variable trong một module). [^3]
- `output "name" {}`: khối cấu hình giá trị đầu ra, dùng để truy cập các thuộc tính từ cấu hình Terraform (ví dụ IP, private dns, ...) và sử dụng chúng cho các mục đích khác.[^3]
- `module "name" {}`: Modules là tập các cấu hình có thể tái sử dụng. Sử dụng modules khi cần quản lý nhất quán các hạ tầng phức tạp với nhiều tài nguyên và nguồn dữ liệu. Khối `module` dùng để sử dụng Modules, tức là module giống như cái function có thể gọi.
- `locals {}`: khối cấu hình các giá trị cục bộ, thực hiện gán tên cho một biểu thức hoặc giá trị, sử dụng để làm cấu hình dễ đọc hơn bằng các tên có ý nghĩa thay vì phải hard-code các giá trị. `locals` không thay đổi được như `variable` trong thời gian chạy. [^4]

## EC2 instance type [^5]

Thông tin cơ bản: `m7i.xlarge`

| Phần     | Nghĩa                                                                                                                                                                    |
| -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `m`      | Họ máy, quyết định tỉ lệ RAM so với CPU: `c` = 2 GiB mỗi vCPU (nặng tính toán), `m` = 4 GiB (cân bằng), `r` = 8 GiB (nặng RAM), `t` = loại burstable (giải thích ở dưới) |
| `7`      | Thế hệ, số càng cao càng mới và thường rẻ hơn trên mỗi đơn vị hiệu năng                                                                                                  |
| `i`      | Loại chip: `i` = Intel, `a` = AMD, `g` = Graviton (chip ARM của AWS)                                                                                                     |
| `xlarge` | Cỡ máy: `large` = 2 vCPU, `xlarge` = 4, `2xlarge` = 8, cứ thế gấp đôi                                                                                                    |

Máy `t` chỉ chạy hết CPU khi còn "tín dụng CPU" (CPU credit). Tải phẳng và chạy liên tục thì tín dụng sẽ cạn, và tùy chế độ máy mà máy bị bóp chậm hoặc bị tính thêm tiền.
Họ `g` (ARM) rẻ hơn, nhưng mọi image container phải có bản arm64. Image Spark tự build trên Windows hiện là amd64. Chọn `i` hoặc `a` cho đỡ rắc rối.

## Triển khai

```plaintext
.terraform.lock.hcl  # Phiên bản provider đã chốt (aws, random), đưa vào git
main.tf              # Cấu hình hạ tầng
outputs.tf           # Cấu hình đầu ra cho cli `terraform output`
README.md
replay.sh.tftpl      # Script cài và chạy bộ phát lại trên máy phát (user_data)
terraform.tf         # Cấu hình bản thân terraform
variables.tf         # Cấu hình các biến
```

### Hạ tầng

Mọi tài nguyên nằm ở vùng `ap-southeast-1` (Singapore).

**Mạng.** 4 máy của cụm nằm trong VPC mặc định (mạng riêng ảo AWS tạo sẵn cho mỗi tài khoản), cùng subnet mặc định của vùng khả dụng `ap-southeast-1a`, nói chuyện với nhau qua IP riêng (private IP). Security group `k3s-cluster` (tường lửa gắn vào máy) cho phép:

- Chiều vào: mọi giao thức từ các máy cùng security group; TCP 32000–32002 và 32100 (Kafka ngoài cụm, `kubernetes/kafka/kafka.yaml`) từ security group `replay`. Không cổng nào mở ra Internet.
- Chiều ra: mọi nơi (tải gói cài đặt, image container, gọi API AWS).

Hai máy phát cùng subnet, trong security group `replay`: chiều ra mọi nơi, chiều vào không mở.

**Máy.** 4 máy EC2 giống nhau:

- Loại máy: `m7i.xlarge` (4 vCPU, 16 GiB RAM)
- Hệ điều hành: Ubuntu 24.04, AMI mới nhất của Canonical tại lúc tạo máy. Canonical ra AMI mới thì máy đang chạy giữ nguyên.
- Ổ gốc: gp3, 100 GB [^6]
- Kiểu thuê: on-demand. Biến `spot_nodes` (mặc định 0) chuyển `spot_nodes` máy đầu tiên, tính từ `control_plane_node`, sang spot: rẻ hơn on-demand khoảng 60%, nhưng AWS có thể thu hồi máy bất cứ lúc nào.

**k3s.** Lần khởi động đầu tiên, mỗi máy chạy script trong `user_data` để cài k3s `v1.34.1+k3s1` [^7]:

- `control_plane_node`: chạy k3s ở chế độ server (API server ở cổng 6443, đồng thời vẫn chạy Pod).
- `worker_nodes` (3 máy): chạy k3s ở chế độ agent, gia nhập cụm qua `https://<IP riêng của server>:6443`.
- Server và agent dùng chung một token do `random_password` sinh, chỉ gồm chữ và số.

**Máy phát.** `replay_nodes` gồm hai máy `replay A`, `replay B`, mỗi máy đóng vai một hệ thống thẻ (phát giao dịch và nhãn của một nguồn):

- Loại máy: biến `replay_instance_type`, mặc định `c7i.large` (2 vCPU, 4 GiB RAM); ổ gốc gp3 20 GB; Ubuntu 24.04.
- Kiểu thuê: spot loại persistent, AWS thu hồi thì máy dừng (không xóa), ổ giữ file tiến độ; có chỗ trống lại thì máy chạy tiếp.
- Lần khởi động đầu, máy chạy `replay.sh.tftpl` (Terraform điền giá trị): cài uv, clone repo ở `replay_git_ref` vào `/opt/fraud`, `uv sync --no-dev`, cài AWS CLI, rồi bật dịch vụ systemd `fraud-replay`.
- Mỗi lần khởi động, `fraud-replay` kéo dữ liệu của nguồn mình từ `s3://<bucket>/replay-input/<nguồn>/`, rồi chạy `fraud_lambda.replay.producer --source <nguồn>` với `--days`, `--first-day`, `--sample` từ biến `replay_days`, `replay_first_day`, `replay_sample`; `REPLAY_ALPHA` lấy từ biến `replay_alpha`, phải bằng giá trị trong `kubernetes/apps/kustomization.yaml`. Bộ phát lỗi (Kafka chưa sẵn sàng, chưa có dữ liệu) thì systemd chạy lại sau 10 giây. Tiến độ lưu ở `/var/lib/fraud-replay/state.json`.
- Địa chỉ Kafka là cổng 32100 trên IP riêng của 4 máy cụm.
- Đổi một biến `replay_*` thì Terraform tạo lại hai máy và phát lại từ đầu.

**IAM.** Mỗi máy đội role `super-iam-role` qua instance profile `super-iam-profile`. Role cho phép mọi thao tác trên tài khoản. Hai bên dùng quyền này: SSM Agent trên máy (để vào máy qua Session Manager) và các Pod đọc ghi S3. AMI Ubuntu bật sẵn IMDSv2 với hop limit 2, nên Pod trong k3s lấy được quyền của role.

**S3.** Bucket `fraud-lake-<số tài khoản AWS>` là Data Lake của hệ thống (bronze, silver, gold, checkpoint của Spark). Bucket dùng mặc định của AWS: chặn mọi truy cập công khai, mã hóa phía máy chủ SSE-S3.

### Dựng hạ tầng

Chạy từ thư mục gốc của dự án, cần AWS CLI đã đăng nhập (`aws login`) và Session Manager plugin [^13]. Trên Windows, bộ cài đặt plugin vào `C:\Program Files\Amazon\SessionManagerPlugin\bin` nhưng không thêm thư mục này vào PATH; thiếu thì `aws ssm start-session` báo `SessionManagerPlugin is not found`. Thêm vào PATH của người dùng bằng PowerShell rồi mở terminal mới:

```powershell
[Environment]::SetEnvironmentVariable("Path", [Environment]::GetEnvironmentVariable("Path", "User") + ";C:\Program Files\Amazon\SessionManagerPlugin\bin", "User")
```

Dựng hạ tầng:

```bash
terraform -chdir=aws init
terraform -chdir=aws apply
terraform -chdir=aws output
```

`output` in ra ID của 4 máy cụm, 2 máy phát và tên bucket. Tên bucket điền vào `LAKE_BUCKET` trong `kubernetes/apps/kustomization.yaml`.

Session Manager chỉ vào được máy khi SSM Agent trên máy đã đăng ký với AWS. Máy `running` chưa chắc đã đăng ký: role IAM vừa tạo cần một lúc mới có hiệu lực, trong lúc đó agent thử lại thưa dần, có máy mất trên 15 phút. Kiểm tra đủ 6 máy (4 máy cụm, 2 máy phát) `Online`; máy nào chậm thì khởi động lại để agent thử ngay:

```bash
aws ssm describe-instance-information --region ap-southeast-1 --query 'InstanceInformationList[].[InstanceId,PingStatus]' --output text
aws ec2 reboot-instances --region ap-southeast-1 --instance-ids <id máy chưa Online>
```

k3s cài xong vài phút sau khi máy bật. Vào shell của server bằng Session Manager [^8] rồi kiểm tra cụm có đủ 4 máy `Ready`:

```bash
aws ssm start-session --region ap-southeast-1 --target <control_plane_node_id>
sudo kubectl get nodes
```

### Dùng kubectl từ máy cá nhân

Máy cá nhân không có đường mạng vào cụm; Session Manager chuyển tiếp cổng 6443 của server về `127.0.0.1:6443` trên máy cá nhân [^8]:

```bash
aws ssm start-session --region ap-southeast-1 --target <control_plane_node_id> --document-name AWS-StartPortForwardingSession --parameters "portNumber=6443,localPortNumber=6443"
```

Kubeconfig của k3s nằm ở `/etc/rancher/k3s/k3s.yaml` trên server, đã trỏ sẵn tới `https://127.0.0.1:6443` [^9]. Lấy nội dung bằng `sudo cat /etc/rancher/k3s/k3s.yaml` trong phiên shell của server (`aws ssm start-session --region ap-southeast-1 --target <control_plane_node_id>`), lưu vào `.kube/config` ở thư mục gốc của repo; git bỏ qua thư mục `.kube/` vì file chứa quyền quản trị cụm. Trong lúc phiên chuyển tiếp cổng còn mở, từ thư mục gốc của repo:

```bash
kubectl --kubeconfig .kube/config get nodes
```

Đặt biến môi trường `KUBECONFIG` trỏ tới file này thì các lệnh `kubectl`, `helm` không cần `--kubeconfig`. Trong VS Code, thêm đoạn sau vào `.vscode/settings.json` thì mọi terminal mở sau đó có sẵn biến này (Linux, macOS dùng khóa `terminal.integrated.env.linux`, `terminal.integrated.env.osx`):

```json
"terminal.integrated.env.windows": {
  "KUBECONFIG": "${workspaceFolder}/.kube/config"
}
```

### Dừng và xóa

Khi 4 máy chạy, chi phí khoảng 1,08 USD/giờ: máy 4 × 0,252 USD/giờ [^10], ổ 400 GB × 0,096 USD/GB-tháng [^11], IPv4 công khai 4 × 0,005 USD/giờ [^12].

Hai máy phát tính thêm theo giá spot của `c7i.large`, thay đổi theo thời điểm.

- **Dừng giữa các buổi làm**: `aws ec2 stop-instances --region ap-southeast-1 --instance-ids <6 ID>`. Khi dừng chỉ còn tiền ổ của 4 máy cụm, khoảng 1,26 USD/ngày, cộng ổ 20 GB của mỗi máy phát. Máy phát bật lại thì phát tiếp từ file tiến độ. `start-instances` bật lại; k3s tự chạy cùng máy, IP riêng không đổi nên agent tự nối lại server.
- **Xóa hẳn**: `terraform -chdir=aws destroy`. Bucket còn dữ liệu thì phải làm rỗng trước bằng `aws s3 rm s3://<tên bucket> --recursive`.

## Tham khảo

[^1]: [What is Infrastructure as Code with Terraform? | Terraform | HashiCorp Developer](https://developer.hashicorp.com/terraform/tutorials/aws-get-started/infrastructure-as-code?in=terraform/aws-get-started&utm_source=WEBSITE&utm_medium=WEB_IO&utm_offer=ARTICLE_PAGE&utm_content=DOCS)

[^2]: [Create infrastructure | Terraform | HashiCorp Developer](https://developer.hashicorp.com/terraform/tutorials/aws-get-started/aws-create)

[^3]: [Manage infrastructure | Terraform | HashiCorp Developer](https://developer.hashicorp.com/terraform/tutorials/aws-get-started/aws-manage)

[^4]: [Simplify Terraform configuration with locals | Terraform | HashiCorp Developer](https://developer.hashicorp.com/terraform/tutorials/configuration-language/locals)

[^5]: [Amazon EC2 instance types - Amazon Elastic Compute Cloud](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instance-types.html)

[^6]: [Block device mappings for volumes on Amazon EC2 instances - Amazon Elastic Compute Cloud](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/block-device-mapping-concepts.html)

[^7]: [Quick-Start Guide | K3s](https://docs.k3s.io/quick-start)

[^8]: [Start a session - AWS Systems Manager](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-sessions-start.html)

[^9]: [Cluster Access | K3s](https://docs.k3s.io/cluster-access)

[^10]: [Amazon EC2 On-Demand Pricing](https://aws.amazon.com/ec2/pricing/on-demand/)

[^11]: [Amazon EBS pricing](https://aws.amazon.com/ebs/pricing/)

[^12]: [Amazon VPC pricing](https://aws.amazon.com/vpc/pricing/)

[^13]: [Install the Session Manager plugin on Windows - AWS Systems Manager](https://docs.aws.amazon.com/systems-manager/latest/userguide/install-plugin-windows.html)
