# Nội dung slide: Hệ thống phân tán cảnh báo gian lận thẻ theo kiến trúc Lambda

## Slide 1: Nội dung

1. Giới thiệu bài toán
2. Dữ liệu và đặc trưng
3. Kiến trúc dữ liệu lớn theo mô hình Lambda
4. Phương pháp đánh giá
5. Tổng kết

# Phần 1. Giới thiệu bài toán

## Slide 2: Bối cảnh bài toán

- Thanh toán thẻ là dòng giao dịch rất lớn và liên tục
  - SEPA 2021: ≈ 5,40 nghìn tỷ EUR thanh toán bằng thẻ
  - Gian lận chiếm 0,028% giá trị, tức ≈ 1,53 tỷ EUR trong năm 2021
  - Gian lận không cần thẻ vật lý (CNP) chiếm ≈ 84% giá trị gian lận [1]
- Dữ liệu giao dịch nằm rải ở nhiều hệ thống xử lý thẻ tách rời [8], nên cần gom về một nơi
- Hai áp lực đồng thời:
  - **Khối lượng và tốc độ**: nhận dòng giao dịch liên tục, đồng thời lưu toàn bộ lịch sử
  - **Hai thang thời gian lệch nhau**: điểm rủi ro cần có trong vài giây, nhãn thật chỉ có sau nhiều ngày (**độ trễ phản hồi nhãn**)

## Slide 3: Thách thức kỹ thuật đối với Hệ thống Phát hiện Gian lận (FDS)

- Một FDS thường gồm nhiều tầng kiểm soát:
  - Kiểm tra bảo mật tại thiết bị đầu cuối
  - Luật chặn cứng chạy tức thì
  - **Mô hình học máy** ước lượng xác suất rủi ro của từng giao dịch
- Phần mô hình học máy đặt ra ba thách thức cho hạ tầng dữ liệu:

1. **Đặc trưng tổng hợp trên cửa sổ dài**
   - Hành vi khách trong 1, 7, 30 ngày; rủi ro lịch sử của terminal
   - ≈ 32,7 triệu giao dịch, không nạp hết vào bộ nhớ một máy
   - Phải xử lý theo dòng, theo phân vùng, và **mở rộng ngang** được
2. **Nhất quán đặc trưng giữa huấn luyện và chấm điểm**
   - Huấn luyện tính theo lô, chấm điểm tính tức thì
   - Hai cách tính lệch nhau thì mô hình nhận đầu vào lệch (_training/serving skew_)
3. **Tích hợp nhiều nguồn không đồng nhất**
   - Các nguồn khác nhau về tên trường, kiểu dữ liệu, cách đánh mã và lượng thông tin

## Slide 4: Mục tiêu và phạm vi

- **Mục tiêu**: đường ống dữ liệu phân tán theo kiến trúc Lambda, kiểm chứng bằng bài toán phát hiện gian lận thẻ
- **Phạm vi nghiệp vụ**: nền tảng chấm điểm rủi ro và cảnh báo (_Risk Scoring & Alerting_)
  - Tính xác suất rủi ro cho từng giao dịch
  - Xếp hạng thẻ nghi vấn cho điều tra viên
  - Không tự động chặn giao dịch
- **Thành phần**:

| Tầng | Công nghệ |
|---|---|
| Thu thập | Apache Kafka |
| Lưu trữ gốc | MinIO (chuẩn S3), Parquet + Snappy |
| Batch Layer | Spark, Spark MLlib |
| Speed Layer | Spark Structured Streaming |
| Serving Layer | MongoDB, Dashboard |

- **3V**:
  - Khối lượng ≈ 32,7 triệu giao dịch
  - Tốc độ ≈ 380 giao dịch/giây (cao điểm ≈ 585)
  - Đa dạng: hai nguồn khác định dạng, có cả trường số và trường chữ

# Phần 2. Dữ liệu và đặc trưng

## Slide 5: Hai nguồn dữ liệu

- **Kịch bản**: một ngân hàng có hai hệ thống xử lý thẻ A và B, mỗi hệ thống gửi bản tin theo định dạng riêng
- Không có thông tin cá nhân để nhận ra cùng một người ở hai hệ thống, nên khách của mỗi hệ thống là khách riêng
- Dữ liệu thẻ thật không công khai, nên mỗi hệ thống được thay bằng một bộ dữ liệu tổng hợp:

|                 | Nguồn A                                          | Nguồn B                                         |
| --------------- | ------------------------------------------------ | ----------------------------------------------- |
| Bộ dữ liệu      | Bộ mô phỏng giao dịch [2], tăng quy mô × 10      | Bộ dữ liệu tổng hợp 15 triệu giao dịch [7]      |
| Topic Kafka     | `tx_a`                                           | `tx_b`                                          |
| Số trường       | 5                                                | 18                                              |
| Số giao dịch    | ≈ 17,7 triệu                                     | 15 triệu                                        |
| Số khách        | 50.000 (và 100.000 terminal)                     | 1,97 triệu mã khách                             |
| Tỷ lệ gian lận  | ≈ 0,84%                                          | 4,90%                                           |
| Khoảng thời gian | 2018-04-01 → 2018-09-30 (183 ngày)              | Cùng khoảng                                     |

- Nhãn gian lận của cả hai nguồn **không nằm trong bản tin giao dịch**, mà đi qua một luồng riêng

## Slide 6: Bản tin nguồn A

**Nguồn A** (topic `tx_a`): 5 trường, mã dạng số nguyên

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| `TRANSACTION_ID` | số nguyên | Mã giao dịch |
| `TX_DATETIME` | chuỗi | Thời điểm giao dịch |
| `CUSTOMER_ID` | số nguyên | Mã khách |
| `TERMINAL_ID` | số nguyên | Mã thiết bị đầu cuối |
| `TX_AMOUNT` | số thực | Số tiền |

```json
{"TRANSACTION_ID": 1754150, "TX_DATETIME": "2018-09-30 23:56:36",
 "CUSTOMER_ID": 161, "TERMINAL_ID": 655, "TX_AMOUNT": 54.24}
```

## Slide 7: Bản tin nguồn B

**Nguồn B** (topic `tx_b`): 18 trường, có cả trường số và trường chữ, mã dạng chuỗi

| Nhóm | Trường |
|---|---|
| Định danh, thời gian | `transaction_id`, `customer_id`, `transaction_datetime` |
| Giao dịch | `transaction_amount`, `merchant_category`, `merchant_location`, `card_present_cnp`, `order_shipping_speed` |
| Mạng và phiên | `ip_address_type`, `network_carrier_type`, `session_duration_sec`, `failed_attempts_before_success` |
| Xác thực | `cvv_match_status`, `three_ds_auth_result`, `tokenization_used` |
| Tài khoản | `account_age_days`, `account_credential_change_recency`, `segment` |

```json
{"transaction_id": "TXN_0_0000001", "transaction_datetime": "2018-06-14 19:42:07",
 "customer_id": "CUST_A_0016056", "transaction_amount": 109.24,
 "merchant_category": "electronics", "merchant_location": "same_country",
 "card_present_cnp": "cnp_online", "order_shipping_speed": "same_day",
 "ip_address_type": "corporate", "network_carrier_type": "wifi",
 "session_duration_sec": 50.9, "failed_attempts_before_success": 0,
 "cvv_match_status": "cvv2_match", "three_ds_auth_result": "frictionless_pass",
 "tokenization_used": "emv_chip_token", "account_age_days": 1059,
 "account_credential_change_recency": "no_recent_change", "segment": "A_established"}
```

- **Chỉ lấy dữ liệu thô**: bộ gốc có 34 cột, giữ 17 cột là dữ kiện của chính giao dịch hoặc tài khoản; bỏ 16 cột đã qua xử lý đặc trưng; tách cột nhãn `is_fraud` ra luồng nhãn; việc tính đặc trưng do đường ống của đồ án làm
- **`transaction_datetime` được gán**: bộ gốc chỉ có khung giờ (đêm, sáng, chiều, tối); ngày chọn đều trong 183 ngày, giờ chọn đều trong đúng khung giờ gốc

## Slide 8: Luồng nhãn

**Topic `fraud_feedbacks`**, chung cho cả hai nguồn:
- Nhãn đến từ bộ phận điều tra chung của ngân hàng cho cả hai hệ thống; mã giao dịch của hai hệ thống có thể trùng nên bản ghi nhãn ghi kèm `SOURCE`
- Chỉ phát cho giao dịch gian lận, đúng $d = 7$ ngày sau giao dịch
- Giao dịch không có phản hồi thì coi là hợp pháp

| Trường | Ý nghĩa |
|---|---|
| `SOURCE` | Hệ thống thẻ: `A` hoặc `B` |
| `TRANSACTION_ID` | Mã giao dịch gian lận, dạng chuỗi |
| `TX_FRAUD` | Luôn bằng `1` |
| `FEEDBACK_DATETIME` | Thời điểm giao dịch + 7 ngày |

```json
{"SOURCE": "A", "TRANSACTION_ID": "1754150", "TX_FRAUD": 1,
 "FEEDBACK_DATETIME": "2018-10-07 23:56:36"}
```

## Slide 9: Phát lại theo thời gian nén

- **Vấn đề**: dữ liệu là các bộ dữ liệu tĩnh trải trên 183 ngày, cần phát lại thành dòng sự kiện vào Kafka
  - Phát đúng nhịp thật thì một lượt chạy kéo dài 183 ngày, tải chỉ ≈ 2 giao dịch/giây
- **Cách làm**: bộ phát lại nén 183 ngày mô phỏng vào **1 ngày thật**, hệ số $\alpha = 183$; mỗi sự kiện gửi vào Kafka tại thời điểm thật:
  $$t_{\text{wall}} = T_{0,\text{wall}} + \frac{t_{\text{event}} - T_{0,\text{sim}}}{\alpha}$$
- **Hai đồng hồ**:
  - Thời gian mô phỏng: thời điểm ghi trong bản tin, không bị ghi đè; mọi logic nghiệp vụ (cửa sổ đặc trưng, độ trễ nhãn, cờ ban đêm/cuối tuần) tính trên đồng hồ này, giữ nguyên
  - Thời gian thật: đồng hồ máy chạy hệ thống; dùng cho chu kỳ xử lý, độ trễ, thông lượng
- **Kết quả**:

| Đại lượng | Giá trị |
|---|---|
| 1 ngày mô phỏng | ≈ 7,9 phút thật |
| Độ trễ nhãn 7 ngày | ≈ 55 phút thật |
| Tải nguồn A | ≈ 205 giao dịch/giây (cao điểm ≈ 350) |
| Tải nguồn B | ≈ 174 giao dịch/giây (cao điểm ≈ 235) |
| Tổng | ≈ **380** giao dịch/giây (cao điểm ≈ **585**) |

## Slide 10: Đặc trưng

| Nhóm               | Biến                                                                                                      | Nguồn                   |
| ------------------ | --------------------------------------------------------------------------------------------------------- | ----------------------- |
| Thời gian (2)      | `TX_DURING_WEEKEND`, `TX_DURING_NIGHT`                                                                    | A, B                    |
| Khách hàng (7)     | Số giao dịch, số tiền trung bình trong $n \in \{1, 7, 30\}$ ngày [3]; tỷ lệ số tiền so với trung bình 30 ngày | A, B                    |
| Terminal (6) [3]   | Số giao dịch, tỷ lệ gian lận trong $n \in \{1, 7, 30\}$ ngày                                              | A (B không có terminal) |

- **Đầu vào mô hình**: mã và thời điểm chỉ dùng để tính đặc trưng, mọi trường còn lại của bản tin vào thẳng mô hình
  - Nguồn A (16) = số tiền + 2 thời gian + 7 khách hàng + 6 terminal
  - Nguồn B (24) = 15 trường bản tin + 2 thời gian + 7 khách hàng
- **Cửa sổ khách làm tròn theo giờ**: từ đầu giờ $h - (24n - 1)$ đến $t$, kể cả giao dịch hiện tại
  - Hệ thống lưu sẵn số giao dịch và tổng tiền của mỗi khách theo từng giờ; cửa sổ $n$ ngày là phép cộng các giờ đó
- **Cửa sổ terminal dịch lùi theo độ trễ nhãn** [3]: giao dịch gần hiện tại chưa có nhãn, nên cửa sổ kết thúc trước ngày giao dịch khoảng $d = 7$ ngày
- **Một module đặc trưng dùng chung**: Batch dùng để tạo tập huấn luyện, Speed dùng để chấm điểm (thách thức 2)

# Phần 3. Kiến trúc dữ liệu lớn theo mô hình Lambda

## Slide 11: Kiến trúc tổng thể

```
Hệ thống thẻ A ─┐
                ├─ Replay producer ──► Kafka: tx_a, tx_b, fraud_feedbacks
Hệ thống thẻ B ─┘                         │                      │
                                          ▼                      ▼
                          Speed Layer (Structured          3 truy vấn ghi
                          Streaming): chuẩn hóa,                 │
                          tính đặc trưng, chấm điểm              ▼
                                          │                MinIO (Parquet)
                                          │                  bronze: bản tin nguyên dạng
                                          │                  silver: giao dịch đã chuẩn hóa
                                          │                  gold:   đặc trưng, mô hình
                                          │                      │          ▲
                                          │                      ▼          │
                                          ▼                Batch Layer (Spark, MLlib):
                              Serving Layer (MongoDB) ◄──  chuẩn hóa, tổng hợp, đặc trưng,
                                          │                thống kê, mô hình
                                          ▼
                                      Dashboard
```

- **Batch Layer**: tính chính xác trên toàn bộ lịch sử trong Data Lake, chạy theo từng ngày mô phỏng; huấn luyện mô hình
- **Speed Layer**: chấm điểm từng giao dịch mới trong 1–2 giây
- **Serving Layer**: hợp nhất kết quả của Batch và Speed để tính đặc trưng; lưu điểm rủi ro và thống kê cho Dashboard
- **Chịu sự cố**: lượt chạy kéo dài 1 ngày thật; bộ phát lại lưu vị trí đã phát, streaming dùng checkpoint, batch chạy lại đúng ngày bị lỗi

## Slide 12: Thu thập: Apache Kafka

- **Cổng tiếp nhận duy nhất** cho 3 luồng sự kiện từ bộ phát lại:
  - `tx_a`, `tx_b`: giao dịch của từng nguồn, giữ nguyên định dạng nguồn
  - `fraud_feedbacks`: nhãn phản hồi
- **Message key**:
  - Giao dịch dùng mã khách làm key: giao dịch của một khách vào cùng partition, đúng thứ tự gửi; tải chia đều giữa các partition
  - Nhãn dùng (`SOURCE`, `TRANSACTION_ID`) làm key
- **Bộ đệm**: khi Spark xử lý chậm hơn đầu vào (lúc cao điểm), sự kiện dồn trên đĩa Kafka
  - Mỗi micro-batch đọc tối đa `maxOffsetsPerTrigger` bản ghi
  - Thời gian lưu trên Kafka dài hơn toàn bộ lượt chạy

## Slide 13: Data Lake trên MinIO

- Bucket `s3a://fraud-lake/`; định dạng Parquet nén Snappy; phân vùng theo ngày mô phỏng `day=YYYY-MM-DD`
- **Ba vùng dữ liệu** [9]:

| Vùng | Thư mục | Nội dung | Bên ghi |
|---|---|---|---|
| bronze | `bronze/tx_a/`, `bronze/tx_b/`, `bronze/fraud_labels/` | Bản tin nguyên dạng và nhãn | 3 truy vấn ghi từ Kafka |
| silver | `silver/transactions/<nguồn>/`, `silver/quarantine/<nguồn>/` | Giao dịch đã chuẩn hóa; bản tin lỗi kèm lý do | Batch, Tác vụ 1 |
| gold | `gold/features/<nguồn>/`, `gold/models/<nguồn>/<phiên bản>/` | Đặc trưng (không có nhãn); mô hình | Batch, Tác vụ 1 và 2 |

- **Bronze** là nguồn dữ liệu gốc của Batch: chỉ ghi thêm, không sửa; nhãn nằm riêng và được ghép theo `tx_id` khi cần
- **Silver và gold** là dữ liệu dẫn xuất, luôn tính lại được từ bronze
- **Ghi bronze**: mỗi topic một truy vấn streaming, checkpoint riêng nên mỗi bản ghi được ghi đúng một lần; mỗi lần ghi gom ≥ 1 giờ mô phỏng (≥ 30 giây thật), mỗi ngày trong micro-batch thành một file

## Slide 14: Chuẩn hóa về khung chung

- **Mỗi nguồn một bảng silver**:
  - 5 trường chung có cùng tên và kiểu: `tx_id`, `source`, `event_time`, `customer_id`, `amount`
  - Trường riêng: nguồn A giữ `terminal_id`, nguồn B giữ 14 thuộc tính

| Khác biệt giữa hai nguồn                                                                                           | Cách xử lý                                      |
| ------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------- |
| Tên và kiểu trường khác nhau (`TX_AMOUNT` và `transaction_amount`; mã số nguyên và mã chuỗi; thời gian dạng chuỗi) | Ánh xạ về tên và kiểu của khung chung           |
| Mã của hai nguồn có thể trùng                                                                                      | Thêm tiền tố nguồn: `A:161`, `B:CUST_A_0016056` |
| Thiếu mã, thiếu thời gian, số tiền $\le 0$, thời gian ngoài khoảng chạy                                            | Đưa vào `silver/quarantine/<nguồn>/`            |
| Bản ghi gửi lặp                                                                                                    | Giữ một bản cho mỗi `tx_id`                     |
| Tập đầu vào và tỷ lệ gian lận khác nhau                                                                            | Mỗi nguồn một mô hình, đánh giá riêng           |

- Một module chuẩn hóa dùng chung, Batch Layer và Speed Layer cùng gọi

## Slide 15: Batch Layer, Tác vụ 1 (hằng ngày)

Chạy mỗi khi một ngày mô phỏng kết thúc và đã có đủ dữ liệu trong bronze (≈ 7,9 phút thật một lần); phải xong trong ≈ 7,4 phút thật.

1. **Chuẩn hóa**: bronze → silver
2. **Tổng hợp khách theo giờ** → Serving Layer
3. **Đặc trưng terminal** (nguồn A): tính sẵn từ các nhãn đã có → Serving Layer
4. **Đặc trưng của các giao dịch trong ngày** → gold, làm tập huấn luyện
5. **Kiểm tra nhất quán**: so với đặc trưng Speed đã tính cho cùng giao dịch
6. **Thống kê** cho Dashboard

## Slide 16: Batch Layer, Tác vụ 2 (huấn luyện lại)

- Chạy mỗi 7 ngày mô phỏng, riêng cho từng nguồn, song song với Tác vụ 1
- Ghép đặc trưng trong gold với nhãn trong bronze thành tập có nhãn
- **Chia tập theo thời gian** [4], không chia ngẫu nhiên, để mô hình không học trên dữ liệu "tương lai":

```
◄──── huấn luyện: tối đa 60 ngày ────►◄─ bỏ trống 7 ngày ─►◄─ kiểm tra 7 ngày ─►
                                        (bằng độ trễ nhãn)   (gần nhất, đủ nhãn)
```

- **Mô hình**: Random Forest (Spark MLlib)
- **Xuất bản**: lưu mô hình vào gold; Speed Layer tự nạp phiên bản mới

## Slide 17: Speed Layer

- Spark Structured Streaming đọc `tx_a` và `tx_b`, mỗi micro-batch 1 giây
- **Với mỗi giao dịch**:
  1. Chuẩn hóa về khung chung
  2. Tính đặc trưng:
     - Khách hàng: tổng hợp theo giờ trong Serving Layer, cộng các giao dịch của cùng khách trong micro-batch có thời điểm không muộn hơn giao dịch đang xét
     - Terminal: tra bảng Batch đã tính sẵn
  3. Chấm điểm bằng mô hình của nguồn: `risk_score` = xác suất gian lận
  4. Ghi điểm vào Serving Layer
- Cập nhật tổng hợp theo giờ của khách, để micro-batch sau dùng
- **Độ trễ mục tiêu**: 1–2 giây từ Kafka đến lúc có điểm

## Slide 18: Serving Layer (MongoDB)

| Dữ liệu | Bên ghi | Dùng cho |
|---|---|---|
| Tổng hợp khách theo giờ | Batch và Speed | Đặc trưng khách hàng |
| Đặc trưng terminal | Batch | Đặc trưng terminal |
| Giao dịch đã chấm điểm | Speed | Dashboard, kiểm tra nhất quán |
| Thống kê, kiểm đếm theo ngày | Batch | Dashboard, đánh giá |

- **Hợp nhất Batch và Speed** khi tính cửa sổ của khách:

```
cửa sổ 30 ngày của một khách
├──── các ngày Batch đã xử lý: lấy từ Batch ────┼── các ngày sau đó: lấy từ Speed ──┤
```

  Mỗi ngày chỉ do một bên phụ trách, nên không giao dịch nào bị đếm hai lần
- **Dashboard**:
  - Top-$k$ thẻ nghi vấn của từng nguồn trong 3 ngày gần nhất; điểm của thẻ là `risk_score` cao nhất trong ngày
  - Lượng giao dịch, giá trị và tỷ lệ gian lận theo ngày và theo nguồn; nguồn B thêm theo ngành hàng, kênh thanh toán, kết quả xác thực

# Phần 4. Phương pháp đánh giá

## Slide 19: Đánh giá mô hình

- Dữ liệu mất cân bằng nặng: gian lận ≈ 0,84% (A) và 4,90% (B)
  - Ở nguồn A, mô hình đoán mọi giao dịch là hợp pháp vẫn đạt ≈ 99,16% Accuracy
  - ROC-AUC dễ cho kết quả đẹp giả tạo, vì số âm tính thật rất lớn [5]
- **PR-AUC** [5]: diện tích dưới đường Precision–Recall, không phụ thuộc ngưỡng, không chứa $TN$
  $$\text{Precision} = \frac{TP}{TP + FP}, \quad \text{Recall} = \frac{TP}{TP + FN}$$
- **Card Precision@$k$** [6]: điều tra viên kiểm tra tối đa $k = 100$ thẻ mỗi ngày cho mỗi nguồn
  $$CP@k = \frac{\text{Số thẻ có giao dịch gian lận trong Top } k}{k}$$
  - Điểm của thẻ là xác suất cao nhất trong ngày; lấy trung bình qua các ngày của tập kiểm tra
- Tính riêng cho từng nguồn, mỗi lần huấn luyện lại

## Slide 20: Đánh giá hạ tầng

| Chỉ số              | Cách đo                                                    | Tiêu chí đạt                                                                |
| ------------------- | ---------------------------------------------------------- | --------------------------------------------------------------------------- |
| Thông lượng         | Input Rate và Processing Rate của từng micro-batch         | Trung bình Processing ≥ Input; lag về gần 0 sau cao điểm; không mất bản ghi |
| Độ trễ đầu–cuối     | Thời điểm chấm điểm − thời điểm vào Kafka                  | p95, p99 ≈ 1–2 giây                                                         |
| Thời gian Batch     | Thời gian thật mỗi lần chạy                                | Tác vụ 1 < 7,4 phút; Tác vụ 2 ghi theo kích thước tập huấn luyện            |
| Nhất quán đặc trưng | Tỷ lệ giao dịch có đặc trưng Speed khác Batch, theo nguồn  | Gần 0                                                                       |
| Chất lượng tích hợp | Đếm bronze, silver, quarantine, bản lặp theo ngày và nguồn | bronze = silver + quarantine + lặp; quarantine gần 0                        |

# Phần 5. Tổng kết

## Slide 21: Tổng kết

| Thách thức | Cách hệ thống xử lý |
|---|---|
| Cửa sổ dài, dữ liệu lớn | Kafka chia partition theo khách; Spark xử lý theo phân vùng ngày; tổng hợp theo giờ ở MongoDB |
| Nhất quán huấn luyện – chấm điểm | Một module đặc trưng dùng chung; kiểm tra Speed và Batch hằng ngày |
| Nguồn không đồng nhất | Chuẩn hóa về khung chung; mỗi nguồn một bảng silver và một mô hình |
| Độ trễ phản hồi nhãn | Cửa sổ terminal dịch lùi theo độ trễ nhãn; chia tập theo thời gian với khoảng trống 7 ngày |

## Tham khảo

[1] European Central Bank, Report on card fraud in 2020 and 2021 (05/2023)

[2] Reproducible Machine Learning for Credit Card Fraud Detection: Practical Handbook, Transaction data simulator

[3] Reproducible Machine Learning for Credit Card Fraud Detection: Practical Handbook, Baseline feature transformation

[4] Reproducible Machine Learning for Credit Card Fraud Detection: Practical Handbook, Baseline fraud detection system

[5] Reproducible Machine Learning for Credit Card Fraud Detection: Practical Handbook, Threshold-free metrics

[6] Reproducible Machine Learning for Credit Card Fraud Detection: Practical Handbook, Precision top-k metrics

[7] Sidratul, M.; Dewanjee, S., CreditTransAct: A Profile-Driven Dataset for Scalable Credit Card Fraud Detection, Mendeley Data, V1 (2026)

[8] Javelin Strategy & Research, Convergence and Control: The Future of Credit Issuing Platforms (02/2026)

[9] Databricks, What is the medallion lakehouse architecture?
