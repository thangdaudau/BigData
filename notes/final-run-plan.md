# Kế hoạch lượt chạy cuối

Lượt chạy cuối phát lại đủ 183 ngày mô phỏng trên cụm AWS, bắt đầu từ Data Lake và MongoDB rỗng, đúng như giai đoạn khởi động ở `notes/summary.md` mục 3. Số liệu của lượt này là số liệu của báo cáo. Tài liệu này ghi thiết lập, trình tự, các tình huống lỗi được gây ra có chủ đích và cách tính từng chỉ số.

## 1. Mục tiêu

Lượt chạy trả lời sáu câu hỏi:

1. **Đạt tiêu chí không**: hệ thống có đạt các tiêu chí ở `notes/summary.md` mục 4.2 (thông lượng, độ trễ đầu-cuối, thời gian Batch Layer, nhất quán đặc trưng, chất lượng tích hợp) suốt 183 ngày, kể cả giờ cao điểm.
2. **Chịu lỗi**: khi một thành phần dừng giữa chừng (mục 4 dưới đây), hệ thống có tự chạy tiếp, không mất và không đếm trùng giao dịch, và mất bao lâu để trở lại mức bình thường.
3. **Dư năng lực**: Speed Layer xử lý được tối đa bao nhiêu giao dịch mỗi giây, so với tải cao điểm ≈ 1.246 giao dịch/giây (`notes/summary.md` mục 2.3).
4. **Tài nguyên và dữ liệu tích lũy**: CPU, bộ nhớ các thành phần dùng thật so với phần được dành; dung lượng S3, Kafka, MongoDB sau 183 ngày; dữ liệu nào tăng theo thời gian, dữ liệu nào giữ cố định nhờ dọn dẹp.
5. **Mô hình theo thời gian**: PR-AUC và Card Precision@100 (CP@100, `notes/summary.md` mục 4.1) của 23 phiên bản mô hình mỗi nguồn, cùng thời gian huấn luyện theo kích thước tập huấn luyện.
6. **Mở rộng ngang**: thêm executor thì Batch Layer chạy nhanh hơn bao nhiêu (mục 6).

## 2. Thiết lập

Mọi giá trị dưới đây là giá trị mặc định đang có trong repo; lượt chạy không đổi tham số nào.

| Hạng mục | Giá trị | Nơi quy định |
|---|---|---|
| Phiên bản | Image `fraud-lambda:0.3.4` (tag git `v0.3.4`); máy phát cài bộ phát lại từ cùng tag (`-var replay_git_ref=v0.3.4`) | `kubernetes/apps/kustomization.yaml`, `aws/variables.tf` |
| Máy | 4 máy `m7i.xlarge` on-demand (cụm k3s, 16 vCPU, 64 GiB), 2 máy phát `c7i.large` spot, vùng `ap-southeast-1` | `notes/summary.md` mục 5.1 |
| Thành phần trong cụm | Kafka 4.3.2 (3 node, 3 partition mỗi topic, 3 bản sao), MongoDB 7.0.14 (replica set 3 thành viên), Spark 4.2.1 | `notes/summary.md` mục 5.2 |
| Tài nguyên Spark | `stream`: driver 1 core, 2 executor × 2 core; mỗi lần Tác vụ 1 hoặc Tác vụ 2: driver 1 core, 2 executor × 1 core | `notes/summary.md` mục 5.2 |
| Dữ liệu | 183 ngày (2018-04-01 → 2018-09-30), ≈ 32,7 triệu giao dịch, phát toàn bộ khách (`replay_sample = 1`), từ ngày 0 (`replay_first_day = 0`) | `README.md` chương 4, mục 8.6 |
| Thời gian nén | α = 382: 1 ngày mô phỏng ≈ 226 giây thật, cả lượt ≈ 11 giờ 30 phút thật | `notes/summary.md` mục 2.3 |
| Speed Layer | Micro-batch 1 giây, tối đa 20.000 bản tin mỗi micro-batch | `README.md` chương 5 |
| Huấn luyện | Ngày đầu 27, mỗi 7 ngày; kiểm tra 7 ngày, khoảng trống 7 ngày, huấn luyện tối đa 60 ngày; Random Forest 50 cây, độ sâu 10 | `notes/summary.md` mục 3.2 |

Ngày cuối (182) không đóng (`notes/summary.md` mục 3.1), nên Batch Layer xử lý ngày 0–181 và huấn luyện ở các ngày 27, 34, …, 181: 23 lần mỗi nguồn.

## 3. Trình tự

Phiên `aws login` chỉ sống ≈ 12 giờ, ngắn hơn lượt chạy, nên mọi lệnh AWS của lượt chạy dùng access key của user IAM vận hành. Trước khi dựng: tắt các chương trình nặng trên máy cá nhân (máy giữ đường chuyển tiếp cổng tới cụm suốt lượt chạy). Lượt chạy bắt đầu buổi sáng để các tình huống lỗi ở mục 4 rơi vào ban ngày.

Dựng và kiểm tra theo `README.md` mục 8.2–8.5, với `terraform -chdir=aws apply -var replay_git_ref=v0.3.4`. Dữ liệu chỉ đưa lên `replay-input/` (mục 8.6) sau khi `stream` đã ở trạng thái `RUNNING`, để Speed Layer không bắt đầu bằng một khối tồn đọng trên Kafka.

**T0** là thời điểm bộ phát lại bắt đầu phát, lấy từ dòng "Phát từ …" trong log của bộ phát lại trên từng máy phát (mục 8). Mốc của lượt chạy tính theo T0:

| Thời điểm | Sự kiện |
|---|---|
| T0 | Hai máy phát bắt đầu phát ngày 0 |
| T0 + ≈ 1 giờ 46 phút | Ngày 27 đóng, huấn luyện lần đầu; trước đó Speed Layer chưa chấm điểm |
| T0 + ≈ 11 giờ 30 phút | Bộ phát lại phát xong ngày 182 |
| Sau đó | Chờ Tác vụ 1 của ngày 181 và Tác vụ 2 của ngày 181 xong, thu số liệu (mục 8), chạy thí nghiệm mở rộng ngang (mục 6), xóa hạ tầng (`README.md` mục 8.7) |

Cả lượt, tính cả dựng, thí nghiệm mở rộng ngang và xóa, ≈ 14 giờ 10 phút. Chi phí EC2 theo giá ngày 2026-12-13 (on-demand `m7i.xlarge` 0,252 USD/giờ, spot `c7i.large` ≈ 0,05 USD/giờ) ≈ 1,10 USD/giờ, tức ≈ 16 USD cho cả lượt, chưa tính ổ đĩa và S3. Chi phí thật lấy từ AWS Cost Explorer sau lượt chạy.

## 4. Tình huống lỗi

Mỗi tình huống gây ra một lần, cách nhau ít nhất 20 ngày mô phỏng (≈ 75 phút thật) để hệ thống trở lại bình thường trước lần sau, và tránh các ngày huấn luyện (27 + 7k). Mỗi lần gây lỗi ghi một dòng vào `faults.csv` (cột `at`: giờ UTC dạng `2026-12-14T08:49:26Z`, `code`: L1…L6, `note`: ghi chú).

| # | Ngày mô phỏng (≈ T0 +) | Tình huống | Cách gây | Hệ thống phải làm gì (`notes/summary.md`) |
|---|---|---|---|---|
| L1 | 45 (2 giờ 49 phút) | Driver Speed Layer dừng | `kubectl delete pod -n fraud stream-driver` | Spark Operator dựng lại driver; ba truy vấn ghi bronze và Speed Layer đọc tiếp từ checkpoint (mục 3, 3.3) |
| L2 | 65 (4 giờ 05 phút) | Bộ điều phối dừng giữa lúc Tác vụ 1 đang chạy | `kubectl delete pod -n fraud -l app=orchestrator` | Pod mới xóa SparkApplication còn sót, làm tiếp từ `T_batch` (mục 3, 5.2) |
| L3 | 85 (5 giờ 20 phút) | Một broker Kafka dừng | `kubectl delete pod` một Pod `fraud-kafka-dual-role-*` | Mỗi partition còn 2 bản sao đồng bộ, máy phát và Spark vẫn ghi đọc được (mục 5.2) |
| L4 | 105 (6 giờ 35 phút) | Thành viên primary của MongoDB dừng | `kubectl delete pod` Pod primary của `fraud-mongo` | Replica set bầu primary mới, các thành phần ghi tiếp |
| L5 | 128 (8 giờ 02 phút) | Một máy worker dừng 10 phút | Dừng rồi bật lại một máy EC2 worker (không phải control plane) | Mất một bản sao Kafka và một bản sao MongoDB; Pod Spark trên máy đó được dựng lại trên máy khác (mục 5.2) |
| L6 | 150 (9 giờ 25 phút) | Máy phát A dừng 2 phút, như khi AWS thu hồi máy spot | Dừng rồi bật lại máy `replay A` | Máy phát làm tiếp từ file tiến độ; ngày chỉ đóng khi mốc của cả hai nguồn qua (mục 3.1, 5.1) |

Bộ phát lại chạy lại thì phát tiếp từ thời gian mô phỏng đã lưu, nên sau L6 nguồn A đi sau nguồn B ≈ 2 phút × 382 ≈ 12,7 giờ mô phỏng đến hết lượt.

## 5. Chỉ số và cách tính

Định nghĩa và tiêu chí đạt của các chỉ số mục 4.2 nằm ở `notes/summary.md` mục 4.2; mục này chỉ ghi dữ liệu lấy từ đâu và tính thế nào.

### 5.1. Theo từng chỉ số

| Chỉ số | Dữ liệu | Cách tính |
|---|---|---|
| Thông lượng, consumer lag | `stream_progress`, truy vấn `speed` | Input Rate = số giao dịch / thời gian thật từ micro-batch có dữ liệu đầu tiên đến cuối cùng; Processing Rate = số giao dịch / tổng thời gian xử lý các micro-batch có dữ liệu. Consumer lag: lớn nhất, trung vị, vẽ theo thời gian |
| Độ trễ đầu-cuối | `speed_latency` | Cộng các ô 0,1 giây, lấy p50/p95/p99 (cận trên của ô) và độ trễ lớn nhất theo năm cách chia: cả lượt; cả lượt trừ các khoảng hồi phục sau lỗi; từng nguồn; từng ngày mô phỏng; từng giờ trong ngày mô phỏng (cao điểm là các giờ có nhiều giao dịch nhất). Giờ thật đổi sang giờ mô phỏng theo công thức $\text{sim\_now}$ ở `notes/summary.md` mục 2.3, với $T_{0,\text{wall}}$, $T_{0,\text{sim}}$ lấy từ từng dòng "Phát từ …" của máy phát nguồn đó |
| Thời gian Tác vụ 1 | `daily_metrics` (`batch_seconds`, `steps`) và `kubectl logs --timestamps deploy/orchestrator` | Thời gian cả tác vụ = khoảng giữa hai dòng "Batch ngày D" và "Batch ngày D: mã …" (bộ điều phối kiểm tra mỗi 2 giây nên dòng đầu cách lúc ngày đóng không quá 2 giây). Đặc trưng terminal sẵn sàng sau: khởi động pod (cả tác vụ trừ `batch_seconds` của nguồn B và bước `cleanup`) cộng bước `terminal` |
| Thời gian Tác vụ 2 | `meta` (kết quả đánh giá từng phiên bản) | `train_seconds` theo số dòng tập huấn luyện |
| Nhất quán đặc trưng | `daily_metrics` (`feature_mismatch_rate`, `n_compared`) | Từng ngày, từng nguồn |
| Chất lượng tích hợp | `daily_metrics` (`n_bronze`, `n_silver`, `n_quarantine`, `n_duplicates`, `n_late`) | Kiểm tra bronze = silver + quarantine + lặp ở từng ngày, từng nguồn |
| Không mất giao dịch | `daily_metrics` và `data/prepared/` | Với từng ngày, từng nguồn: `n_bronze` − `n_duplicates` + `n_late` (ghi ở document của ngày sau) phải bằng số dòng của file `data/prepared/<nguồn>/day=…/data.parquet`. Số bản ghi nhãn trong phân vùng ngày $k$ của `bronze/fraud_labels/` phải bằng số giao dịch gian lận của ngày $k - 7$ ở cả hai nguồn; nhãn của ngày 176–182 đến sau ngày cuối nên không được phát |
| Mô hình | `meta` | PR-AUC, CP@100 của từng phiên bản, từng nguồn |

### 5.2. Hồi phục sau lỗi

Với mỗi tình huống ở mục 4:

- **Thời gian hồi phục**: từ lúc gây lỗi đến khi độ trễ p99 của từng micro-batch trở về dưới phân vị 95 của chính nó trong 1 giờ thật trước lúc gây lỗi (lần đầu sau đỉnh, tìm trong 1 giờ sau lỗi). Consumer lag không dùng được cho việc này: micro-batch đầu tiên sau khi chạy lại đọc hết phần tồn nếu phần tồn dưới 20.000 bản tin, nên lag đo sau micro-batch đó vẫn bằng 0.
- **Ảnh hưởng**: micro-batch lớn nhất, độ trễ đầu-cuối lớn nhất và p99 trong khoảng hồi phục; thời gian các lần Tác vụ 1 bắt đầu trong khoảng đó so với hạn.
- **Tính đúng**: ở các ngày bị ảnh hưởng, ba kiểm tra cuối ở bảng mục 5.1 (nhất quán đặc trưng, chất lượng tích hợp, không mất giao dịch) vẫn đạt.

### 5.3. Năng lực tối đa của Speed Layer

Sau L1, L3, L5, Speed Layer đọc phần tồn trên Kafka bằng các micro-batch lớn. Năng lực tối đa là Processing Rate gộp của các micro-batch từ 5.000 bản tin trở lên (≈ 4 lần số giao dịch của 1 giây cao điểm), đem so với tải cao điểm.

### 5.4. Tài nguyên

- CPU từng máy EC2: chỉ số `CPUUtilization` của CloudWatch, chu kỳ 5 phút, cả lượt.
- CPU và bộ nhớ từng Pod: `tools/sample_top.sh` ghi `kubectl top pods -n fraud` mỗi 60 giây (metrics-server có sẵn trong k3s); tính trung vị và lớn nhất theo nhóm Pod, so với phần được dành ở `notes/summary.md` mục 5.2.
- Bộ nhớ driver Speed Layer: các trường bộ nhớ trong `stream_progress`.

### 5.5. Dữ liệu tích lũy

Đo ở ngày ≈ 60 và cuối lượt (mục 8):

- S3: dung lượng và số file từng vùng (`bronze/<topic>`, `silver/`, `gold/`, `_checkpoints/`).
- Kafka: dung lượng mỗi bản sao partition của từng topic.
- MongoDB: dung lượng và số document từng collection; số collection `customer_hourly_batch_*` và `customer_hourly_speed_*` còn giữ.

Dữ liệu ở S3 và Kafka tăng theo số ngày đã phát; các collection có dọn dẹp ở `notes/summary.md` mục 3.4 phải giữ kích thước gần như không đổi sau ngày 30.

## 6. Thí nghiệm mở rộng ngang

Chạy sau khi đã thu số liệu của lượt chính (mục 8), trên cùng cụm, khi Speed Layer đã hết dữ liệu. Mỗi lần chạy một job Batch Layer với số executor cho trước (mỗi executor 1 core, 2 GiB, như cấu hình ở `notes/summary.md` mục 5.2), không sửa code: `tools/scale_run.py` tạo SparkApplication như bộ điều phối, chỉ đổi số executor, chờ xong rồi in thời gian.

| Job | Ngày | Số executor | Số lần |
|---|---|---|---|
| Tác vụ 1 (`daily.py`) | 181 | 1, 2, 4 | 2 lần mỗi cấu hình |
| Tác vụ 2 (`train.py`) | 181 | 1, 2, 4 | 1 lần mỗi cấu hình |

Đo thời gian cả job (gồm khởi động pod), thời gian trong driver (`batch_seconds`, `steps` của Tác vụ 1; `train_seconds` của Tác vụ 2). Job chạy lại ghi đè `daily_metrics` của ngày 181, mô hình và kết quả đánh giá `day181`, nên chỉ chạy sau khi đã xuất số liệu. Thời gian ước lượng ≈ 40 phút.

Speed Layer xử lý mỗi micro-batch trong một partition (`notes/summary.md` mục 3.3), nên thí nghiệm này chỉ đo Batch Layer; Speed Layer được đo bằng năng lực tối đa ở mục 5.3.

## 7. Ảnh chụp dashboard

Chụp dashboard (`README.md` chương 10) ở ba thời điểm: ≈ T0 + 2 giờ (sau mô hình đầu tiên), ≈ T0 + 6 giờ, và cuối lượt. Mỗi lần chụp ra một ảnh cho mỗi mục của trang (cắt theo tiêu đề mục), rộng 1.600 px. Ảnh lưu ở `reports/final-run/`.

## 8. Thu thập số liệu

Các lệnh dưới đây chạy từ thư mục gốc của repo, `KUBECONFIG` trỏ tới cụm.

| Số liệu | Khi nào | Lệnh |
|---|---|---|
| CPU, bộ nhớ từng Pod | Suốt lượt, bật ngay khi `stream` chạy | `bash tools/sample_top.sh top.log` (chạy nền; dừng thì chạy lại, file được ghi tiếp) |
| Log bộ điều phối | Trước L2 và cuối lượt (L2 thay Pod của nó) | `kubectl logs --timestamps -n fraud deploy/orchestrator > orchestrator-<lần>.log` (`<lần>` là `trước-L2` hoặc `cuối`; tương tự `giữa`, `cuối` ở các dòng dưới) |
| Log máy phát | Cuối lượt, trên từng máy phát (Session Manager) | `journalctl -u fraud-replay -o short-iso-precise --utc --no-pager \| grep "Phát từ"`, lưu thành `replay-a.log`, `replay-b.log` |
| Collection chỉ số, dung lượng MongoDB và S3, số nhãn ở bronze | Ngày ≈ 60 và cuối lượt | `kubectl exec -i -n fraud deploy/dashboard -- python3 - < tools/dump_metrics.py > dump-<lần>.jsonl` |
| Dung lượng Kafka | Ngày ≈ 60 và cuối lượt | `kubectl exec -n fraud fraud-kafka-dual-role-0 -- /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server localhost:9092 --describe --topic-list tx_a,tx_b,fraud_feedbacks > kafka-<lần>.txt` |
| CPU từng máy EC2 | Cuối lượt | `aws cloudwatch get-metric-statistics --namespace AWS/EC2 --metric-name CPUUtilization --dimensions Name=InstanceId,Value=<id> --period 300 --statistics Average Maximum --start-time <T0> --end-time <cuối lượt>` cho từng máy |
| Mở rộng ngang | Sau khi có `dump-cuối.jsonl` | `kubectl exec -i -n fraud deploy/orchestrator -- python3 - <job> 181 <số executor> < tools/scale_run.py >> scale.jsonl` cho từng dòng của bảng mục 6 |

Sau khi xóa hạ tầng, tính toàn bộ chỉ số mục 5 và 6:

```bash
uv run --group report python tools/run_report.py --dump dump-giữa.jsonl --dump dump-cuối.jsonl --orchestrator-log orchestrator-trước-L2.log --orchestrator-log orchestrator-cuối.log --replay-log A=replay-a.log --replay-log B=replay-b.log --faults faults.csv --top top.log --kafka kafka-cuối.txt --scale scale.jsonl --prepared data/prepared --out reports/final-run
```

Lệnh ghi `report.md` cùng biểu đồ consumer lag, thời gian Tác vụ 1 theo ngày và chất lượng mô hình vào `reports/final-run/`; thư mục này cùng `faults.csv` được đưa vào git. File `dump-*.jsonl` lớn nên chỉ giữ ở máy cá nhân. Kết quả độ trễ của lượt này thay cho lượt đo 2 ngày ở `notes/summary.md` mục 3.3.
