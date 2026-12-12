# Triển khai và CI/CD

Quy trình đưa hệ thống lên AWS lần đầu, và cách mọi thay đổi về sau đi từ máy lập trình viên tới cụm. Ba nơi tham gia:

- **GitHub** (`thangdaudau/BigData`): code, manifest Kubernetes, CI (GitHub Actions).
- **Docker Hub** (`daudaucsffdd654/fraud-lambda`): image chung của ứng dụng.
- **AWS** (vùng `ap-southeast-1`): cụm k3s trên 4 máy EC2 và bucket S3 làm Data Lake, dựng bằng Terraform.

```text
                 git push / git tag
lập trình viên ─────────────────────▶ GitHub ──(CI: kiểm tra, build)──▶ Docker Hub
                                        │                                  │
                                        │ Argo CD đọc manifest             │ máy trong cụm kéo image
                                        ▼                                  ▼
                               Argo CD ─────────▶ cụm k3s trên EC2 ─────▶ S3, MongoDB
```

Hai cơ chế tách nhau: **CI** (GitHub Actions) kiểm tra code và tạo image; **CD** là Argo CD chạy trong cụm, kéo manifest từ GitHub về và áp. Không có thành phần nào bên ngoài cần quyền vào cụm. Hạ tầng (Terraform) chạy tay từ máy cá nhân.

## 1. Chuẩn bị (một lần)

**Công cụ trên máy cá nhân**

| Công cụ | Dùng để |
|---|---|
| AWS CLI, đăng nhập bằng `aws login` | Terraform và mọi lệnh `aws` |
| Session Manager plugin | Vào shell của máy EC2, chuyển tiếp cổng API của cụm về máy cá nhân |
| Terraform | Dựng và xóa hạ tầng (`aws/`) |
| kubectl, Helm | Làm việc với cụm, cài Argo CD |
| Docker | Build image ở máy cá nhân (khi không dùng CI) |
| kubeconform, kube-linter | Kiểm tra manifest (`python kubernetes/check.py`) |

**Hạn mức EC2.** Cụm cần 16 vCPU (4 máy `m7i.xlarge`, mỗi máy 4 vCPU). Tài khoản AWS mới có hạn mức 8 vCPU cho máy on-demand họ A, C, D, H, I, M, R, T, Z (mã hạn mức `L-1216C47A`) và 8 vCPU cho máy spot cùng họ (`L-34B43A08`). Xem và xin nâng hạn mức, AWS thường duyệt trong vài giờ đến vài ngày:

```bash
aws service-quotas get-service-quota --region ap-southeast-1 --service-code ec2 --quota-code L-1216C47A
aws service-quotas request-service-quota-increase --region ap-southeast-1 --service-code ec2 --quota-code L-1216C47A --desired-value 16
```

**GitHub.** Trong Settings của repo, mục Secrets and variables → Actions:

- Variable `DOCKERHUB_USERNAME`: tên tài khoản Docker Hub.
- Secret `DOCKERHUB_TOKEN`: access token tạo ở Docker Hub (Account settings → Personal access tokens), quyền Read & Write.

**Docker Hub.** Kho image `fraud-lambda` để công khai: máy trong cụm kéo image không cần đăng nhập.

## 2. Dựng hạ tầng

```bash
terraform -chdir=aws init
terraform -chdir=aws apply
terraform -chdir=aws output
```

Terraform tạo 4 máy EC2 cài sẵn k3s, IAM role cho máy, security group và bucket S3 (chi tiết trong `aws/README.md`). Khi hạn mức on-demand chưa đủ 16 vCPU, thuê một phần máy theo giá spot bằng biến `spot_nodes`, vd `terraform -chdir=aws apply -var spot_nodes=2` (2 máy spot, 2 máy on-demand).

k3s sẵn sàng vài phút sau khi máy bật. Mở đường tới API của cụm (để chạy trong một terminal riêng suốt buổi làm việc) và lấy kubeconfig về `.kube/config` theo `aws/README.md` mục "Dùng kubectl từ máy cá nhân". Các lệnh `kubectl`, `helm` trong tài liệu này giả định biến `KUBECONFIG` trỏ tới file đó:

```bash
kubectl get nodes
```

Đủ 4 máy `Ready` là xong. Tên bucket trong `terraform -chdir=aws output` phải trùng `LAKE_BUCKET` trong `kubernetes/apps/kustomization.yaml`.

## 3. Image phiên bản đầu

Image tag phải trùng `newTag` trong `kubernetes/apps/kustomization.yaml`. Hai cách:

- **Qua CI**: `git tag v0.1.0 && git push origin v0.1.0` (mục 6).
- **Từ máy cá nhân**:

  ```bash
  docker login
  docker build -f docker/spark/Dockerfile -t daudaucsffdd654/fraud-lambda:0.1.0 .
  docker push daudaucsffdd654/fraud-lambda:0.1.0
  ```

## 4. Cài Argo CD và dựng hệ thống

```bash
helm install argocd argo-cd --repo https://argoproj.github.io/argo-helm --version 10.20.9 --namespace argocd --create-namespace -f kubernetes/argocd/values.yaml
kubectl create namespace fraud
kubectl create secret generic fraud-user-password -n fraud --from-literal=password=<mật khẩu chỉ gồm chữ và số>
kubectl apply -f kubernetes/argocd/root.yaml
```

Secret `fraud-user-password` chứa mật khẩu của user MongoDB `fraud`; mật khẩu chỉ nằm trong cụm, không nằm trong git. Sau lệnh cuối, Argo CD tự dựng mọi thứ theo thứ tự phụ thuộc (cơ chế ở `kubernetes/README.md`): ba operator, cụm Kafka, replica set MongoDB, rồi ứng dụng.

Repo đang công khai nên Argo CD đọc được không cần đăng nhập. Repo chuyển sang riêng tư thì cấp cho Argo CD một fine-grained personal access token chỉ có quyền đọc nội dung repo:

```bash
kubectl create secret generic fraud-repo -n argocd --from-literal=type=git --from-literal=url=https://github.com/thangdaudau/BigData.git --from-literal=username=thangdaudau --from-literal=password=<token>
kubectl label secret fraud-repo -n argocd argocd.argoproj.io/secret-type=repository
```

## 5. Kiểm tra sau khi dựng

```bash
kubectl get applications -n argocd
kubectl get kafkatopics -n fraud
kubectl get mongodbcommunity -n fraud
kubectl get sparkapplications -n fraud
kubectl get pods -n fraud -o wide
```

| Lệnh | Đạt khi |
|---|---|
| `get applications` | Cả 7 Application `Synced` và `Healthy` |
| `get kafkatopics` | `tx-a`, `tx-b`, `fraud-feedbacks` có `READY` là `True` |
| `get mongodbcommunity` | `fraud-mongo` ở pha `Running` |
| `get sparkapplications` | `stream` ở trạng thái `RUNNING` |
| `get pods -o wide` | 3 Pod `fraud-kafka-dual-role-*` nằm trên 3 máy khác nhau; 3 Pod `fraud-mongo-*` cũng vậy |

Từ lúc áp `root.yaml` tới khi đạt hết mất khoảng 10 phút. Sau đó bộ phát lại có thể bắt đầu gửi dữ liệu; tiến độ xem trên dashboard (`kubectl port-forward -n fraud svc/dashboard 8501:8501`, mở http://localhost:8501), các lệnh vận hành khác ở `kubernetes/README.md`.

## 6. CI/CD

### Các job CI

`.github/workflows/ci.yml` chạy trên GitHub Actions:

| Job | Khi nào chạy | Làm gì |
|---|---|---|
| `check` | Mọi push, mọi pull request | `ruff check`, `ruff format --check`, `pyright`, `pytest` |
| `manifests` | Mọi push, mọi pull request | `python3 kubernetes/check.py`: manifest đúng schema (kubeconform) và theo `.kube-linter.yaml` (kube-linter) |
| `image` | Mọi push, mọi pull request | Build image từ `docker/spark/Dockerfile`; kiểm tra `docker-compose.dev.yml` hợp lệ |
| `publish` | Push tag `vX.Y.Z`, sau khi 3 job trên qua | Build image từ commit của tag, đẩy `daudaucsffdd654/fraud-lambda:X.Y.Z` lên Docker Hub, ghi `X.Y.Z` vào `newTag` của `kubernetes/apps/kustomization.yaml` trên nhánh chính và commit |

### Argo CD (CD)

Argo CD kiểm tra repo mỗi 3 phút. Thấy nhánh chính khác cụm thì áp phần khác biệt (`automated`), đưa thay đổi làm tay bằng `kubectl` về như trong git (`selfHeal`), xóa tài nguyên không còn trong git (`prune`). Trạng thái từng Application xem bằng `kubectl get applications -n argocd` hoặc giao diện Argo CD (`kubernetes/README.md` mục "Lệnh vận hành").

### Luồng của từng loại thay đổi

**Đổi code Python** (`src/`, `docker/`):

1. Push lên một nhánh, mở pull request; `check`, `manifests`, `image` phải qua.
2. Merge vào `main`.
3. Gắn tag phiên bản mới và đẩy tag:

   ```bash
   git switch main && git pull
   git tag v0.2.0
   git push origin v0.2.0
   ```

4. Job `publish` đẩy image `0.2.0` và commit `newTag: "0.2.0"` lên `main`.
5. Argo CD áp commit đó: Deployment `orchestrator`, `dashboard` thay Pod bằng image mới; Spark Operator dừng rồi chạy lại SparkApplication `stream` với image mới, `stream` đọc tiếp Kafka từ checkpoint trên S3. ConfigMap cấu hình nhận `SPARK_IMAGE` mới, nên các job `daily`, `train` tạo sau đó dùng image mới.

**Đổi cấu hình Kubernetes** (`kubernetes/`: số executor, bộ nhớ, `REPLAY_ALPHA`, phiên bản operator...): pull request, merge vào `main`; Argo CD áp trong vòng 3 phút. Không cần tag. Đổi giá trị trong ConfigMap thì `stream`, `orchestrator`, `dashboard` được dựng lại với cấu hình mới (cơ chế ở `kubernetes/README.md` mục "Ứng dụng").

**Đổi hạ tầng** (`aws/`): chạy tay `terraform -chdir=aws plan` để xem trước, rồi `terraform -chdir=aws apply`. CI không chạy Terraform. File trạng thái `aws/terraform.tfstate` chứa token của k3s, chỉ nằm trên máy chạy Terraform, không đưa vào git.

### Quay về phiên bản cũ

Image cũ vẫn còn trên Docker Hub. Đưa `newTag` về phiên bản cũ bằng một commit, vd hủy commit của job `publish`:

```bash
git revert <commit "Triển khai fraud-lambda X.Y.Z">
git push origin main
```

Argo CD áp lại image cũ như một thay đổi bình thường.

## 7. Dừng và xóa

- **Dừng máy giữa các buổi làm**: theo `aws/README.md` mục "Dừng và xóa". Bật lại thì k3s, Argo CD và mọi Pod tự chạy lại; Kafka, MongoDB giữ dữ liệu trên ổ của máy.
- **Xóa hẳn**: làm rỗng bucket rồi xóa hạ tầng.

  ```bash
  aws s3 rm "s3://$(terraform -chdir=aws output -raw s3_bucket)" --recursive
  terraform -chdir=aws destroy
  ```

  Mọi thứ trong cụm (Argo CD, Kafka, MongoDB, dữ liệu trên ổ của máy) mất cùng các máy EC2. Image trên Docker Hub và repo GitHub giữ nguyên, nên dựng lại chỉ cần làm lại từ mục 2.
