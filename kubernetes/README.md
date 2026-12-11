# Kubernetes

Thư mục này mô tả toàn bộ phần chạy trên cụm Kubernetes của hệ thống: Kafka, MongoDB, Spark và ứng dụng. Cụm thật là k3s trên 4 máy EC2, do Terraform trong `aws/` dựng (`aws/README.md`, cả cách dùng `kubectl` từ máy cá nhân). Lệnh trong file này chạy từ thư mục gốc của dự án.

## Cây thư mục

```text
kubernetes/
├── README.md
├── check.py                      # kiểm tra manifest: kubeconform + kube-linter
├── argocd/                       # Argo CD: triển khai cái gì, lấy từ đâu
│   ├── values.yaml               #   giá trị Helm khi cài Argo CD
│   ├── root.yaml                 #   Application gốc, trỏ tới argocd/apps/
│   └── apps/                     #   mỗi file một Application (một thành phần)
│       ├── strimzi.yaml          #     operator Kafka (chart Helm)
│       ├── kafka.yaml            #     → kubernetes/kafka/
│       ├── mongodb-operator.yaml #     operator MongoDB (chart Helm)
│       ├── mongodb.yaml          #     → kubernetes/mongodb/
│       ├── spark-operator.yaml   #     Spark Operator (chart Helm)
│       └── fraud.yaml            #     → kubernetes/apps/
├── kafka/
│   ├── kafka.yaml                # cụm Kafka 3 node (KafkaNodePool + Kafka)
│   └── topics.yaml               # 3 topic: tx_a, tx_b, fraud_feedbacks
├── mongodb/
│   └── mongodb.yaml              # replica set MongoDB 3 thành viên
└── apps/                         # ứng dụng, dựng bằng kustomize
    ├── kustomization.yaml        # image, ConfigMap fraud-config, danh sách file
    ├── kustomizeconfig.yaml      # cho kustomize thay image trong SparkApplication
    ├── rbac.yaml                 # quyền của bộ điều phối với SparkApplication
    ├── stream.yaml               # Speed Layer (SparkApplication chạy liên tục)
    ├── orchestrator.yaml         # bộ điều phối Batch Layer (Deployment)
    └── dashboard.yaml            # dashboard Streamlit (Deployment + Service)
```

Ngoài thư mục này còn `../.kube-linter.yaml` (quy tắc của kube-linter) và `../docker/spark/Dockerfile` (image chung của ứng dụng).

## Cách hệ thống được triển khai

**Operator và tài nguyên tùy biến.** Kafka, MongoDB và Spark đều chạy theo một mẫu: một *operator* (chương trình chạy trong cụm) thêm vào Kubernetes một loại tài nguyên mới (*custom resource*, vd `kind: Kafka`), rồi đọc các tài nguyên loại đó và dựng Pod, ổ đĩa, Service tương ứng. File trong `kafka/`, `mongodb/` là các tài nguyên như vậy; `apps/stream.yaml` là một `SparkApplication`.

**Argo CD và GitOps.** Argo CD là một chương trình chạy trong cụm, liên tục so trạng thái cụm với nội dung repo git và áp phần khác biệt. Git là nơi duy nhất quyết định cụm chạy gì: muốn đổi thì sửa file, commit, push. Thay đổi làm tay bằng `kubectl` bị Argo CD đưa về như trong git (`selfHeal`); tài nguyên bị xóa khỏi git thì bị xóa khỏi cụm (`prune`).

Đơn vị của Argo CD là *Application*: một nguồn (thư mục trong repo git, hoặc chart Helm ở một kho chart) cùng nơi áp (cụm, namespace). Dự án dùng mẫu *app of apps*: Application gốc `root` trỏ tới `argocd/apps/`, thư mục chứa 6 Application con:

| Application | Nguồn | Dựng ra |
|---|---|---|
| `strimzi` | chart `strimzi-kafka-operator` 1.3.1 | Operator Strimzi |
| `kafka` | `kubernetes/kafka/` | Cụm Kafka 4.3.2: 3 node, mỗi node vừa là controller KRaft vừa là broker; 3 topic, mỗi topic 3 partition, 3 bản sao |
| `mongodb-operator` | chart `mongodb-kubernetes` 1.17.0 | Operator MongoDB |
| `mongodb` | `kubernetes/mongodb/` | Replica set MongoDB 7.0.14 gồm 3 thành viên, user `fraud` |
| `spark-operator` | chart `spark-operator` 2.6.1 của Kubeflow (Spark 4.2.1) | Spark Operator, ServiceAccount `spark-operator-spark` cho driver |
| `fraud` | `kubernetes/apps/` | Speed Layer, bộ điều phối, dashboard |

Các Application đồng bộ song song. Tài nguyên tùy biến (vd `Kafka`) áp thất bại khi operator của nó chưa cài xong; Argo CD thử lại theo `retry` (sau 30 giây, nhân đôi mỗi lần, tối đa 10 phút) tới khi thành công.

**Namespace.** Argo CD nằm trong namespace `argocd`. Mọi thứ còn lại nằm trong namespace `fraud`, vì mỗi operator theo dõi namespace nơi nó được cài và Pod chỉ đọc được Secret cùng namespace.

## Ứng dụng

Mọi thành phần của ứng dụng dùng chung image `<tài khoản Docker Hub>/fraud-lambda` (Spark 4.2.1, connector Kafka và S3A, code trong `src/`). Kho image trên Docker Hub để công khai, máy trong cụm kéo image không cần đăng nhập.

| Thành phần | Tài nguyên | Việc |
|---|---|---|
| Speed Layer | SparkApplication `stream` | Chạy liên tục `jobs/stream.py`: 3 truy vấn ghi bronze và truy vấn chấm điểm; Spark Operator dựng lại driver khi driver dừng |
| Bộ điều phối | Deployment `orchestrator` | Tạo SparkApplication `daily-<ngày>-...` cho từng ngày đã đóng và `train-<ngày>-...` mỗi 7 ngày, theo dõi tới khi xong; Spark Operator xóa mỗi SparkApplication 1 giờ sau khi xong |
| Dashboard | Deployment + Service `dashboard` | Streamlit đọc MongoDB, cổng 8501 |

Cấu hình chung nằm trong ConfigMap `fraud-config`, sinh từ `apps/kustomization.yaml`: địa chỉ Kafka (`fraud-kafka-kafka-bootstrap:9092`), tên database, bucket, vùng AWS, `REPLAY_ALPHA`, và `SPARK_IMAGE` (image của các SparkApplication do bộ điều phối tạo, kustomize chép từ image của bộ điều phối). `MONGO_URI` lấy từ khóa `connectionString.standard` của Secret `fraud-mongo-admin-fraud`, do operator MongoDB sinh. Quyền đọc ghi S3 đến từ IAM role của máy EC2.

## Tài nguyên và bố trí

Request là phần CPU và bộ nhớ Kubernetes dành riêng cho Pod khi xếp Pod lên máy; limit bộ nhớ là mức mà Pod vượt qua thì bị dừng. Mọi container có CPU request, memory request và memory limit bằng memory request; CPU limit để trống, Pod dùng thêm được CPU đang rảnh của máy. Pod Spark có bộ nhớ bằng `memory` cộng 40% cho phần ngoài JVM (mặc định của Spark với ứng dụng Python trên Kubernetes).

| Pod | Số Pod | CPU request mỗi Pod (vCPU) | Bộ nhớ mỗi Pod |
|---|---|---|---|
| Kafka | 3 | 0,5 | 2 GiB (heap JVM 1 GiB) |
| MongoDB (`mongod`) | 3 | 0,5 | 2 GiB |
| `stream`: driver / executor | 1 / 2 | 1 / 2 | 2,8 GiB |
| `daily`: driver / executor | 1 / 2 | 0,5 / 1 | 2,8 GiB |
| `train`: driver / executor | 1 / 2 | 0,5 / 1 | 2,8 GiB |
| `orchestrator` / `dashboard` | 1 / 1 | 0,1 / 0,1 | 256 MiB / 512 MiB |

Lúc `daily` và `train` chạy cùng lúc, tổng request là ≈ 13,2 vCPU và ≈ 38 GiB, chưa tính operator, Argo CD và thành phần hệ thống của k3s; cụm có 16 vCPU và 64 GiB (4 máy m7i.xlarge).

Ba Pod Kafka ưu tiên nằm trên ba máy khác nhau, ba Pod MongoDB cũng vậy, nên một máy hỏng chỉ mất một bản sao. Ổ đĩa của Kafka (50 GiB mỗi node) và MongoDB do provisioner `local-path` của k3s cấp, nằm trên ổ gốc của máy chạy Pod. Mỗi partition Kafka giữ dữ liệu tối đa 7 ngày và 4 GiB.

## Dựng lần đầu

Cần có: `kubectl` trỏ tới cụm (`kubectl config current-context`), `helm`, repo đã đẩy lên GitHub.

1. Điền các giá trị đánh dấu `ĐIỀN`, rồi commit và push:
   - `argocd/root.yaml`, `argocd/apps/{kafka,mongodb,fraud}.yaml`: địa chỉ repo GitHub.
   - `apps/kustomization.yaml`: tên tài khoản Docker Hub, tên bucket (`terraform -chdir=aws output`).

2. Đẩy image phiên bản đầu, tag trùng `newTag` trong `apps/kustomization.yaml`:

   ```bash
   docker login
   docker build -f docker/spark/Dockerfile -t <tài khoản Docker Hub>/fraud-lambda:0.1.0 .
   docker push <tài khoản Docker Hub>/fraud-lambda:0.1.0
   ```

3. Cài Argo CD:

   ```bash
   helm install argocd argo-cd --repo https://argoproj.github.io/argo-helm --version 10.20.9 --namespace argocd --create-namespace -f kubernetes/argocd/values.yaml
   ```

4. Tạo các Secret không nằm trong git. Mật khẩu của user MongoDB `fraud` chỉ gồm chữ và số:

   ```bash
   kubectl create namespace fraud
   kubectl create secret generic fraud-user-password -n fraud --from-literal=password=<mật khẩu>
   ```

   Repo GitHub để riêng tư thì Argo CD cần quyền đọc repo, cấp bằng một fine-grained personal access token chỉ có quyền đọc nội dung repo:

   ```bash
   kubectl create secret generic fraud-repo -n argocd --from-literal=type=git --from-literal=url=https://github.com/<tài khoản>/<repo>.git --from-literal=username=<tài khoản> --from-literal=password=<token>
   kubectl label secret fraud-repo -n argocd argocd.argoproj.io/secret-type=repository
   ```

5. Áp Application gốc; từ đây Argo CD tự dựng phần còn lại:

   ```bash
   kubectl apply -f kubernetes/argocd/root.yaml
   kubectl get applications -n argocd
   ```

   Xong khi cả 7 Application có `SYNC STATUS` là `Synced` và `HEALTH STATUS` là `Healthy`.

6. Kiểm tra trước khi chạy bộ phát lại: ba topic có cột `READY` là `True`, MongoDB ở pha `Running`, SparkApplication `stream` ở trạng thái `RUNNING`:

   ```bash
   kubectl get kafkatopics -n fraud
   kubectl get mongodbcommunity -n fraud
   kubectl get sparkapplications -n fraud
   ```

## Thay đổi và ra phiên bản

**Đổi cấu hình** (số executor, bộ nhớ, `REPLAY_ALPHA`, ...): sửa file trong `kubernetes/`, commit, push. Argo CD kiểm tra repo mỗi 3 phút và áp thay đổi.

**Ra phiên bản code mới**: gắn tag git dạng `vX.Y.Z` rồi đẩy tag lên GitHub:

```bash
git tag v0.2.0
git push origin v0.2.0
```

Job `publish` trong `.github/workflows/ci.yml` chạy sau khi các job kiểm tra qua: build image từ commit của tag, đẩy `<tài khoản Docker Hub>/fraud-lambda:0.2.0` lên Docker Hub, ghi `0.2.0` vào `newTag` của `apps/kustomization.yaml` trên nhánh chính rồi commit. Argo CD thấy commit đó và cập nhật `stream`, `orchestrator`, `dashboard`; các SparkApplication tạo sau đó dùng image mới. Job cần biến `DOCKERHUB_USERNAME` và secret `DOCKERHUB_TOKEN` (access token tạo trên Docker Hub) trong Settings của repo GitHub.

## Kiểm tra manifest

```bash
python kubernetes/check.py
```

Script dựng `apps/` bằng kustomize rồi kiểm tra mọi manifest bằng hai công cụ:

- **kubeconform**: tài nguyên đúng schema của Kubernetes 1.34 và của CRD (Strimzi, MongoDB, Spark Operator, Argo CD; schema lấy từ kho CRDs-catalog trên GitHub, lưu đệm trong `~/.cache/kubeconform`). Trường gõ sai hoặc không tồn tại bị báo lỗi.
- **kube-linter**: Deployment, Pod, Service theo `.kube-linter.yaml`: bộ kiểm tra mặc định (chạy bằng user không phải root, hệ thống file gốc chỉ đọc, ...) và quy tắc tài nguyên ở mục trên.

Cài trên Windows: `winget install stackrox.kube-linter YannHamon.kubeconform`. Job `manifests` của CI chạy cùng script này. Khi Claude Code sửa file YAML trong `kubernetes/`, hook `.claude/hooks/check_k8s.sh` chạy script và trả lỗi về cho Claude Code.

## Lệnh vận hành

| Việc | Lệnh |
|---|---|
| Trạng thái các Application | `kubectl get applications -n argocd` |
| Giao diện Argo CD (https://localhost:8080, user `admin`) | `kubectl port-forward -n argocd svc/argocd-server 8080:443` |
| Mật khẩu `admin` của Argo CD | `kubectl get secret argocd-initial-admin-secret -n argocd -o go-template="{{.data.password \| base64decode}}"` |
| Các job Spark và trạng thái | `kubectl get sparkapplications -n fraud` |
| Log của Speed Layer | `kubectl logs -n fraud stream-driver -f` |
| Log của bộ điều phối | `kubectl logs -n fraud deploy/orchestrator -f` |
| Dashboard (http://localhost:8501) | `kubectl port-forward -n fraud svc/dashboard 8501:8501` |
| Pod và máy đang chạy Pod | `kubectl get pods -n fraud -o wide` |
