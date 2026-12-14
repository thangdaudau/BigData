# Hệ thống phân tán cảnh báo gian lận thẻ theo kiến trúc Lambda

## 1. Giới thiệu bài toán và Mục tiêu đồ án

### 1.1. Đặt vấn đề

Thanh toán thẻ tạo ra một dòng giao dịch rất lớn và liên tục. Riêng khu vực thanh toán chung bằng đồng euro (SEPA) năm 2021, tổng giá trị thanh toán bằng thẻ đạt khoảng 5,40 nghìn tỷ EUR. Gian lận chỉ chiếm $0,028\%$ giá trị đó, nhưng vẫn tương đương 1,53 tỷ EUR thiệt hại trong một năm; trong đó gian lận không cần thẻ vật lý (Card-Not-Present, xem mục 2.1) chiếm khoảng $84\%$ giá trị gian lận [1].

Về số lượng, Visa xử lý 257,5 tỷ giao dịch trong năm tài chính 2025 [11], Mastercard hơn 175 tỷ giao dịch trong năm 2025 [12], và UPI (Unified Payments Interface, hệ thống chuyển tiền tức thời giữa tài khoản ngân hàng của Ấn Độ) 228 tỷ giao dịch trong năm 2025 [13]. Chia cho số giây trong năm, mức trung bình lần lượt là ≈ 8.200, ≈ 5.500 và ≈ 7.200 giao dịch/giây. Ở Việt Nam, NAPAS (Công ty Cổ phần Thanh toán Quốc gia Việt Nam, đơn vị chuyển mạch giao dịch thẻ và chuyển khoản giữa các ngân hàng) xử lý bình quân hơn 32 triệu giao dịch mỗi ngày trong năm 2025, ngày cao điểm hơn 50 triệu, tức trung bình ≈ 370 và ≈ 580 giao dịch/giây [14]. Năm 2018, hệ thống xử lý của Visa nằm ở 4 trung tâm trên 3 châu lục, đồng bộ với nhau theo thời gian thực, với năng lực hơn 65.000 bản tin giao dịch mỗi giây [15].

Trong một ngân hàng phát hành thẻ, dữ liệu giao dịch thường không nằm ở một chỗ: các hệ thống xử lý thẻ tách rời nhau, dữ liệu bị chia theo sản phẩm, mạng lưới thanh toán hoặc nhà cung cấp [8]. Hệ thống phát hiện gian lận phải gom các nguồn này về một nơi.

Bài toán đặt ra hai áp lực đồng thời:

- **Khối lượng và tốc độ**: hệ thống phải tiếp nhận dòng giao dịch liên tục, đồng thời lưu trữ toàn bộ lịch sử để phân tích và huấn luyện mô hình.

- **Hai thang thời gian lệch nhau**: điểm rủi ro của một giao dịch cần có trong vài giây sau khi giao dịch phát sinh, nhưng nhãn thật (gian lận hay hợp pháp) chỉ có sau khi khách hàng khiếu nại hoặc điều tra viên kết luận, tức sau nhiều ngày. Khoảng chờ này gọi là **độ trễ phản hồi nhãn** (_feedback delay_).

### 1.2. Thách thức kỹ thuật đối với Hệ thống Phát hiện Gian lận (FDS)

Một hệ thống phát hiện gian lận (Fraud Detection System - FDS) thường gồm nhiều tầng kiểm soát: kiểm tra bảo mật tại thiết bị đầu cuối, luật chặn cứng chạy tức thì, và mô hình học máy ước lượng xác suất rủi ro của từng giao dịch.

Phần mô hình học máy đặt ra ba thách thức kỹ thuật chính:

1. **Tính đặc trưng tổng hợp trên cửa sổ thời gian dài**: mô hình không thể chỉ nhìn một giao dịch riêng lẻ mà cần thống kê hành vi của khách hàng (số giao dịch, số tiền trung bình trong 1, 7, 30 ngày) và mức rủi ro lịch sử của thiết bị đầu cuối. Các thống kê này phải tính trên toàn bộ lịch sử khi huấn luyện, và phải luôn cập nhật khi chấm điểm. Ở quy mô đồ án (≈ 32,7 triệu giao dịch), dữ liệu đã không nạp hết được vào bộ nhớ một máy, nên phải được sinh, truyền và xử lý theo dòng và theo phân vùng. Quy mô thực tế còn lớn hơn nhiều bậc, nên kiến trúc phải **mở rộng ngang được**: thêm máy là xử lý được nhiều dữ liệu hơn.

2. **Nhất quán đặc trưng giữa huấn luyện và chấm điểm**: khi huấn luyện, đặc trưng được tính theo lô trên dữ liệu lịch sử; khi chấm điểm, đặc trưng phải tính tức thì trên dòng sự kiện. Nếu hai đường tính theo hai cách khác nhau, mô hình nhận đầu vào lệch so với lúc học (_training/serving skew_) và dự đoán sai.

3. **Tích hợp nhiều nguồn không đồng nhất**: mỗi hệ thống thẻ gửi bản tin giao dịch theo định dạng riêng, khác nhau về tên trường, kiểu dữ liệu, cách đánh mã và lượng thông tin đi kèm. Các trường cùng ý nghĩa phải được đưa về cùng tên và kiểu trước khi tính đặc trưng và thống kê.

### 1.3. Mục tiêu và Phạm vi kỹ thuật của Đồ án

Đồ án thiết kế và triển khai một **đường ống dữ liệu phân tán theo Kiến trúc Lambda**, dùng bài toán phát hiện gian lận thẻ làm kịch bản kiểm chứng.

Trong các mạng thanh toán, mô hình chấm điểm nằm ngay trong luồng cấp phép (_authorization_: ngân hàng phát hành duyệt hoặc từ chối giao dịch). Điểm rủi ro được tính trong lúc bản tin cấp phép đi qua mạng [16], mất dưới 50–100 ms [17][18], trong khi ngân hàng phát hành chỉ có khoảng 2 giây để trả lời [19][20]. Hệ thống của đồ án đứng sau luồng cấp phép: nó chấm điểm giao dịch đã phát sinh, theo micro-batch mỗi 1 giây (mục 3.3), với độ trễ mục tiêu 1–2 giây (mục 4.2b).

**Giới hạn phạm vi nghiệp vụ**: đồ án không can thiệp vào luồng xử lý giao dịch của hệ thống ngân hàng lõi (Core Banking) để tự động chặn giao dịch (tránh khóa nhầm thẻ hợp pháp khi mô hình báo động giả - _False Positive_). Hệ thống chỉ đóng vai trò **Nền tảng Chấm điểm Rủi ro và Cảnh báo** (Risk Scoring & Alerting): tính xác suất rủi ro cho từng giao dịch và xếp hạng các thẻ nghi vấn trên Dashboard để điều tra viên (Fraud Investigators) quyết định tra soát.

Các thành phần cần hoàn thành:

- **Thu thập (Apache Kafka)**: tiếp nhận dòng giao dịch của hai hệ thống thẻ (mục 2.2) và dòng nhãn phản hồi sau khiếu nại hoặc điều tra (mục 2.1), làm bộ đệm giữa nguồn phát và các tầng xử lý.

- **Lưu trữ gốc (Amazon S3)**: Data Lake trên object storage, chia ba vùng: bản tin nguyên dạng của từng nguồn, giao dịch đã chuẩn hóa của từng nguồn, và bảng đặc trưng cùng mô hình (mục 3.1). Dữ liệu lưu dạng **Apache Parquet** nén **Snappy**, phân vùng theo ngày (`day=YYYY-MM-DD`).

- **Batch Layer (Spark + Spark MLlib)**: sau mỗi ngày mô phỏng, chuẩn hóa dữ liệu của hai nguồn, tính các tổng hợp lịch sử phục vụ chấm điểm và các thống kê cho Dashboard; mỗi 7 ngày mô phỏng, huấn luyện lại cho mỗi nguồn một mô hình **Random Forest** (mục 3.2) và đánh giá bằng PR-AUC, Card Precision@k (định nghĩa ở mục 4.1).

- **Speed Layer (Spark Structured Streaming)**: chuẩn hóa và chấm điểm rủi ro cho từng giao dịch ngay khi đọc từ Kafka, dùng đúng các đặc trưng như lúc huấn luyện.

- **Serving Layer (MongoDB)**: lưu các tổng hợp do Batch và Speed Layer tạo ra, hợp nhất chúng khi tính đặc trưng (mục 3.4), và lưu kết quả chấm điểm cùng thống kê cho Dashboard.

- **Phân tích offline**: tỷ lệ gian lận theo từng thuộc tính của giao dịch trên toàn bộ dữ liệu kèm nhãn (mục 2.5).

Dữ liệu của đồ án có đủ ba đặc tính: **khối lượng** (≈ 32,7 triệu giao dịch), **tốc độ** (≈ 790 giao dịch/giây, cao điểm ≈ 1.246, do bộ phát lại nén thời gian theo hệ số $\alpha = 382$ ở mục 2.3; theo thời gian thật, dữ liệu chỉ có ≈ 2 giao dịch/giây, bằng ≈ 1/180 mức trung bình của NAPAS ở mục 1.1) và **đa dạng** (hai nguồn khác khung dữ liệu, gồm cả trường số và trường chữ).

## 2. Nghiệp vụ bài toán và Đặc thù dữ liệu giao dịch

### 2.1. Phân tích nghiệp vụ bài toán phát hiện gian lận thẻ thanh toán

Về mặt nghiệp vụ, gian lận thẻ chia thành hai nhóm chính:

- **Giao dịch trực tiếp tại điểm bán (Card-Present - CP)**: kẻ gian dùng thẻ vật lý tại máy POS hoặc ATM (thẻ bị trộm, sao chép dữ liệu băng từ, thẻ giả). Nhóm này có rào cản vật lý và ngày càng được kiểm soát tốt hơn nhờ thẻ chip EMV.

- **Giao dịch từ xa (Card-Not-Present - CNP)**: kẻ gian giao dịch qua Internet, điện thoại hoặc thư tín bằng thông tin thẻ bị đánh cắp (số thẻ, ngày hết hạn, CVV/CVC, địa chỉ thanh toán) từ các vụ lộ lọt dữ liệu hoặc tấn công giả mạo (phishing). Đây là nhóm gây thiệt hại lớn nhất: khoảng $84\%$ giá trị gian lận thẻ khu vực SEPA năm 2021 [1].

Một FDS hoàn chỉnh kết hợp các lớp kiểm tra tự động với quy trình điều tra thủ công. Đặc thù cốt lõi của nghiệp vụ là **độ trễ phản hồi nhãn**: trạng thái thật của một giao dịch chỉ được xác định sau khi khách khiếu nại hoặc điều tra kết thúc. Đồ án giả định độ trễ này cố định $d = 7$ ngày [4]. Đặc trưng dùng đến nhãn chỉ được tính trên dữ liệu đã qua độ trễ này, để không dùng thông tin chưa có tại thời điểm chấm điểm (_data leakage_).

### 2.2. Hai nguồn dữ liệu

Kịch bản của đồ án: một ngân hàng có **hai hệ thống xử lý thẻ**, gọi là A và B. Mỗi hệ thống gửi bản tin giao dịch theo định dạng riêng và đánh mã khách theo cách riêng. Dữ liệu không có thông tin cá nhân để nhận ra cùng một người ở hai hệ thống, nên khách của mỗi hệ thống được coi là khách riêng.

Dữ liệu giao dịch thật của tổ chức phát hành thẻ không được chia sẻ công khai, nên mỗi hệ thống được thay bằng một bộ dữ liệu tổng hợp.

#### a. Nguồn A: bộ mô phỏng giao dịch

Nguồn A dùng một **bộ mô phỏng giao dịch** có sẵn [2], với các tham số quy mô được tăng lên (mục 2.3).

**Mô hình hành vi** [2]:

- Mỗi khách hàng có tọa độ ngẫu nhiên đều trên lưới $100 \times 100$, mức chi tiêu trung bình $\mu \sim U(5, 100)$, độ lệch chuẩn $\sigma = \mu / 2$, và số giao dịch trung bình mỗi ngày $\lambda \sim U(0, 4)$.
- Mỗi thiết bị đầu cuối (terminal) có tọa độ ngẫu nhiên đều trên cùng lưới.
- Mỗi ngày, số giao dịch của một khách tuân theo phân phối Poisson($\lambda$). Số tiền mỗi giao dịch tuân theo $N(\mu, \sigma)$; giá trị âm được thay bằng số ngẫu nhiên đều trong $[0, 2\mu]$.
- Giờ giao dịch trong ngày tuân theo phân phối chuẩn tâm 12h, độ lệch chuẩn 20.000 giây (≈ 5,6 giờ), cắt trong khoảng $[0\text{h}, 24\text{h})$.
- Giao dịch chỉ diễn ra tại các terminal nằm trong bán kính $r$ quanh khách hàng.

**Các kịch bản gian lận** [2] (số lượng đã nhân theo quy mô, xem bảng ở mục 2.3):

1. _Scenario 1_: mọi giao dịch có số tiền lớn hơn 220 là gian lận.
2. _Scenario 2_: mỗi ngày chọn ngẫu nhiên một số terminal bị xâm nhập; mọi giao dịch tại các terminal đó trong 28 ngày tiếp theo là gian lận (số tiền không đổi).
3. _Scenario 3_: mỗi ngày chọn ngẫu nhiên một số khách hàng bị lộ thông tin thẻ (CNP); trong 14 ngày tiếp theo, 1/3 số giao dịch của họ bị nhân số tiền lên 5 lần và là gian lận. Tần suất giao dịch không tăng.

**Bản tin giao dịch** (topic `tx_a`): 5 trường, không chứa nhãn.

- `TRANSACTION_ID`: mã định danh duy nhất của giao dịch.
- `TX_DATETIME`: thời điểm phát sinh giao dịch.
- `CUSTOMER_ID`: mã khách hàng.
- `TERMINAL_ID`: mã thiết bị đầu cuối.
- `TX_AMOUNT`: số tiền giao dịch.

```json
{
  "TRANSACTION_ID": 17013507,
  "TX_DATETIME": "2018-09-23 23:45:52",
  "CUSTOMER_ID": 20321,
  "TERMINAL_ID": 41484,
  "TX_AMOUNT": 52.47
}
```

#### b. Nguồn B: phần dữ liệu thô của một bộ dữ liệu tổng hợp

Nguồn B lấy từ một bộ dữ liệu tổng hợp 15 triệu giao dịch thẻ tín dụng, gồm 33 cột thuộc tính và cột nhãn `is_fraud` [7].

**Cách sinh dữ liệu của bộ gốc** [7]:

- Giao dịch chia thành bốn phân khúc khách hàng (cột `segment`):

| Phân khúc       | Tỷ trọng giao dịch | Tỷ lệ gian lận | Hồ sơ khách                                  |
| --------------- | ------------------ | -------------- | -------------------------------------------- |
| `A_established` | 40%                | 2,5%           | Có                                           |
| `B_regular`     | 30%                | 4,0%           | Có                                           |
| `C_new`         | 20%                | 7,0%           | Có                                           |
| `D_guest`       | 10%                | 12,0%          | Không: giao dịch vãng lai, sinh từ phân phối chung |

- Hồ sơ khách của ba phân khúc đầu là cố định, gồm mức chi tiêu cơ sở, ngành hàng quen dùng, tuổi tài khoản và lịch sử thay đổi thông tin đăng nhập. Giao dịch của `D_guest` không gắn với lịch sử khách nào.
- Gian lận được sinh theo bốn cụm tín hiệu kết hợp: giao dịch không cần thẻ (Card-Not-Present), dò thẻ bằng bot (Bot/Card Testing), chiếm đoạt tài khoản (Account Takeover) và tốc độ di chuyển địa lý bất thường (Geo-Velocity).
- Nhãn của một phần các trường hợp sát ranh giới được làm nhiễu có kiểm soát, để mô phỏng sự không chắc chắn của nhãn thật.

Bộ gốc đã qua xử lý đặc trưng: nhiều cột là kết quả so sánh với lịch sử của khách hoặc thiết bị, hoặc là cột số đã chia khoảng. Đồ án **chỉ lấy phần dữ liệu thô**, tức các cột là dữ kiện của chính giao dịch hoặc trạng thái tài khoản mà hệ thống nguồn biết trực tiếp. Việc tính đặc trưng do đường ống của đồ án làm (mục 2.4).

Trong 34 cột gốc, đồ án giữ 17 cột, bỏ 16 cột, và tách cột nhãn `is_fraud` ra luồng nhãn (mục c). Bản tin có thêm trường `transaction_datetime` do bước chuẩn bị dữ liệu gán, nên gồm 18 trường.

| Nhóm                 | Trường của bản tin (18)                                                                                    |
| -------------------- | ---------------------------------------------------------------------------------------------------------- |
| Định danh, thời gian | `transaction_id`, `customer_id`, `transaction_datetime`                                                    |
| Giao dịch            | `transaction_amount`, `merchant_category`, `merchant_location`, `card_present_cnp`, `order_shipping_speed` |
| Mạng và phiên        | `ip_address_type`, `network_carrier_type`, `session_duration_sec`, `failed_attempts_before_success`        |
| Xác thực             | `cvv_match_status`, `three_ds_auth_result`, `tokenization_used`                                            |
| Tài khoản            | `account_age_days`, `account_credential_change_recency`, `segment`                                         |

Ngoài hai mã và thời điểm, bản tin có 4 trường số (`transaction_amount`, `session_duration_sec`, `failed_attempts_before_success`, `account_age_days`) và 11 trường chữ. Tập giá trị của các trường chữ (đếm trên file; giá trị của `segment` ở bảng phân khúc phía trên):

| Trường                              | Giá trị                                                                                                     |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `merchant_category`                 | `grocery`, `retail`, `travel`, `utility`, `electronics`, `restaurant`, `healthcare`, `luxury`, `crypto_giftcard` |
| `merchant_location`                 | `home_city`, `same_country`, `neighboring_country`, `foreign_far`                                           |
| `card_present_cnp`                  | `card_present_chip`, `card_present_swipe`, `contactless`, `cnp_online`, `cnp_moto`, `manual_entry`          |
| `order_shipping_speed`              | `standard`, `expedited`, `overnight`, `same_day`, `in_store_pickup`                                         |
| `ip_address_type`                   | `residential`, `corporate`, `vpn`, `proxy`, `datacenter`, `tor`                                             |
| `network_carrier_type`              | `wifi`, `mobile_data`, `corporate_vpn`, `datacenter_hosting`                                                |
| `cvv_match_status`                  | `cvv2_match`, `icvv_match`, `cvv2_mismatch`, `not_provided`                                                 |
| `three_ds_auth_result`              | `frictionless_pass`, `challenge_pass`, `challenge_fail`, `bypassed`, `not_enrolled`                         |
| `tokenization_used`                 | `emv_chip_token`, `network_token_wallet`, `issuer_token`, `raw_pan_online`, `raw_pan_manual_entry`          |
| `account_credential_change_recency` | `no_recent_change`, `changed_within_24h`, `changed_1_7d_ago`, `changed_7_30d_ago`, `not_applicable`         |


| Lý do bỏ                         | Cột bị bỏ (16)                                                                                                                                                                                                                                              |
| -------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Cột số đã chia khoảng            | `transaction_amount_bin`, `geo_velocity_bin`, `geo_distance_bin`, `session_duration_bin`                                                                                                                                                                    |
| Tính từ lịch sử, hoặc là điểm số | `avg_amount_deviation_sigma`, `transaction_velocity_1h`, `merchant_category_vs_history`, `cards_on_device_30d`, `geo_velocity_kmh`, `geo_distance_km`, `country_consistency`, `device_fingerprint_match`, `chargeback_history_count`, `merchant_risk_score` |
| Thừa                             | `time_of_transaction` (thay bằng `transaction_datetime`), `customer_type` (trùng với `segment`)                                                                                                                                                             |


Bộ gốc không có tọa độ và mã thiết bị, nên các tín hiệu về vị trí và thiết bị trong nhóm bị bỏ không tính lại được.

**Thời gian giao dịch**: bộ gốc không có thời điểm giao dịch, chỉ có khung giờ `time_of_transaction` (đêm, sáng, chiều, tối). Khi chuẩn bị dữ liệu phát lại, mỗi giao dịch được gán `transaction_datetime`: ngày chọn ngẫu nhiên đều trong 183 ngày của lượt chạy, giờ chọn ngẫu nhiên đều trong đúng khung giờ gốc. Bước chuẩn bị xử lý file theo từng phần và ghi kết quả theo ngày, để phát lại theo thứ tự thời gian mà không phải nạp cả file.

**Khách hàng** (đếm trên file): 470.000 khách có hồ sơ thuộc ba phân khúc đầu (13,5 triệu giao dịch) và 1,5 triệu mã khách vãng lai của `D_guest`, mỗi mã đúng một giao dịch.

**Bản tin giao dịch** (topic `tx_b`): 18 trường, không chứa nhãn.

```json
{
  "transaction_id": "TXN_0_0000001",
  "transaction_datetime": "2018-05-20 19:46:06",
  "customer_id": "CUST_A_0016056",
  "transaction_amount": 109.24,
  "merchant_category": "electronics",
  "merchant_location": "same_country",
  "card_present_cnp": "cnp_online",
  "order_shipping_speed": "same_day",
  "ip_address_type": "corporate",
  "network_carrier_type": "wifi",
  "session_duration_sec": 50.9,
  "failed_attempts_before_success": 0,
  "cvv_match_status": "cvv2_match",
  "three_ds_auth_result": "frictionless_pass",
  "tokenization_used": "emv_chip_token",
  "account_age_days": 1059,
  "account_credential_change_recency": "no_recent_change",
  "segment": "A_established"
}
```

#### c. Luồng nhãn phản hồi

Nhãn của cả hai nguồn đi chung một luồng (topic `fraud_feedbacks`), tách khỏi luồng giao dịch. Nhãn đến từ bộ phận điều tra chung của ngân hàng cho cả hai hệ thống; mã giao dịch của hai hệ thống có thể trùng nên bản ghi nhãn ghi kèm `SOURCE`. Bản ghi nhãn chỉ phát cho các giao dịch gian lận, đúng $d = 7$ ngày sau giao dịch. Giao dịch không có bản ghi phản hồi được coi là hợp pháp.

- `SOURCE`: hệ thống thẻ của giao dịch (`A` hoặc `B`).
- `TRANSACTION_ID`: mã giao dịch được xác nhận gian lận, dạng chuỗi.
- `TX_FRAUD`: luôn bằng `1`.
- `FEEDBACK_DATETIME`: thời điểm có kết quả, bằng thời điểm giao dịch + 7 ngày.

```json
{
  "SOURCE": "A",
  "TRANSACTION_ID": "17013507",
  "TX_FRAUD": 1,
  "FEEDBACK_DATETIME": "2018-09-30 23:45:52"
}
```

### 2.3. Quy mô dữ liệu và Chiến lược phát lại theo thời gian nén

**Quy mô nguồn A**: các tham số gốc của bộ mô phỏng [2] được nhân 10 về số khách hàng và số terminal, giữ nguyên số ngày. Các tham số phụ thuộc mật độ được chỉnh để giữ nguyên hành vi:

| Tham số                                                      | Bản gốc                            | Đồ án                   |
| ------------------------------------------------------------ | ---------------------------------- | ----------------------- |
| Số khách hàng                                                | 5.000                              | 50.000                  |
| Số terminal                                                  | 10.000                             | 100.000                 |
| Bán kính $r$ (giữ số terminal quanh mỗi khách như gốc, ≈ 80) | 5                                  | ≈ 1,58                  |
| Scenario 2: số terminal bị xâm nhập mỗi ngày                 | 2                                  | 20                      |
| Scenario 3: số khách bị lộ thẻ mỗi ngày                      | 3                                  | 30                      |
| Khoảng thời gian                                             | 183 ngày (2018-04-01 → 2018-09-30) | giữ nguyên              |
| Tổng số giao dịch                                            | 1.754.155                          | 17.689.571              |
| Tỷ lệ gian lận                                               | ≈ 0,84%                            | 0,84%                   |

Số giao dịch trung bình trên mỗi terminal mỗi ngày ≈ 0,97, giữ gần như bản gốc (≈ 0,96).

**Quy mô nguồn B** (đếm trên file): 15.000.000 giao dịch, 1,97 triệu mã khách, tỷ lệ gian lận 4,90%. Thời gian giao dịch được gán trong cùng khoảng 183 ngày (mục 2.2).

Hai nguồn cộng lại ≈ **32,7 triệu giao dịch**.

**Hai đồng hồ**: hệ thống phân biệt rõ hai loại thời gian.

- **Thời gian mô phỏng** (_event time_): thời điểm giao dịch và thời điểm phản hồi ghi trong bản tin, trong khoảng 2018-04-01 → 2018-09-30. Giá trị này **không bị ghi đè**. Ngày mô phỏng được đánh số từ 0: ngày 0 là 2018-04-01, ngày 182 là 2018-09-30.
- **Thời gian thật** (_wall-clock time_): đồng hồ của máy đang chạy hệ thống.

**Phát lại theo thời gian nén**: bộ phát lại (replay producer) đóng vai các nguồn phát (hai hệ thống thẻ và nguồn nhãn), chạy tách khỏi hệ thống và ghi thẳng vào Kafka (trên AWS là hai máy, mỗi máy một hệ thống thẻ cùng nhãn của nó, mục 5.1); nó nén toàn bộ 183 ngày mô phỏng vào **≈ 11 giờ 30 phút thật**, với hệ số nén:

$$\alpha = \frac{T_{\text{end}} - T_{\text{start}}}{11{,}5\text{ giờ}} \approx 381{,}9$$

làm tròn thành $\alpha = 382$, tức một lượt chạy dài 15.811.200 / 382 ≈ 41.391 giây thật. $\alpha$ là một cấu hình chung (biến môi trường `REPLAY_ALPHA`) và phải cùng giá trị ở bộ phát lại và mọi job Spark, vì mỗi thành phần tự quy đổi các tham số thời gian thật ở bảng quy đổi bên dưới theo $\alpha$ của nó.

Mỗi sự kiện được gửi vào Kafka tại thời điểm thật:

$$t_{\text{wall}} = T_{0,\text{wall}} + \frac{t_{\text{event}} - T_{0,\text{sim}}}{\alpha}$$

và tại mọi thời điểm, đồng hồ mô phỏng của hệ thống là:

$$\text{sim\_now} = T_{0,\text{sim}} + \alpha \cdot (\text{wall\_now} - T_{0,\text{wall}})$$

$T_{0,\text{wall}}$ là giờ thật lúc bộ phát lại khởi động lần đầu, $T_{0,\text{sim}}$ là đầu ngày mô phỏng đầu tiên được phát. Bộ phát lại lưu cả hai vào **file tiến độ**, cùng mốc thời gian mô phỏng đã phát tới (mọi sự kiện không muộn hơn mốc đã được Kafka xác nhận), cập nhật mỗi giây. Chạy lại, bộ phát lại vẫn tính theo $T_0$ đã lưu: các sự kiện sau mốc đã quá $t_{\text{wall}}$ được phát dồn ngay, rồi bộ phát lại theo nhịp thường, như một hệ thống thẻ gửi phần tồn sau khi kết nối lại.

Tải đầu vào khi đó:

| Nguồn | Trung bình (giao dịch/giây) | Cao điểm (giao dịch/giây)                                                  |
| ----- | --------------------------- | -------------------------------------------------------------------------- |
| A     | 17,7 triệu / 41.391 ≈ 427   | ≈ 756 (giờ đông nhất trong ngày có ≈ 1,77 lần số giao dịch của một giờ trung bình) |
| B     | 15 triệu / 41.391 ≈ 362     | ≈ 489 (khung 12–18h chứa 33,8% giao dịch, tức ≈ 1,35 lần trung bình)       |
| Tổng  | ≈ **790**                   | ≈ **1.246**                                                                |

**Quy tắc quy đổi tham số**: vì thời gian mô phỏng được giữ nguyên, mọi logic nghiệp vụ tính trên thời điểm giao dịch không phải co giãn. Chỉ những gì đo bằng thời gian thật mới cần quy đổi qua $\alpha$:

| Tham số                                                                                  | Đồng hồ         | Giá trị                                                                                                 |
| ---------------------------------------------------------------------------------------- | --------------- | ------------------------------------------------------------------------------------------------------- |
| Cửa sổ đặc trưng 1 / 7 / 30 ngày, độ trễ $d = 7$ ngày, cờ ban đêm / cuối tuần            | Mô phỏng        | Giữ nguyên, không co giãn                                                                               |
| Độ trễ nhãn 7 ngày                                                                       | Mô phỏng        | Tự động tương ứng ≈ 26 phút thật (bộ phát lại phát nhãn theo `FEEDBACK_DATETIME`)                       |
| 1 ngày mô phỏng                                                                          | Mô phỏng → thật | 86.400 / 382 ≈ 226 giây ≈ **3,8 phút thật**                                                             |
| Batch hàng ngày (mục 3.2)                                                                | Mô phỏng        | Chạy mỗi khi một ngày mô phỏng đóng (≈ 3,8 phút thật)                                                   |
| Huấn luyện lại mô hình                                                                   | Mô phỏng        | Mỗi 7 ngày mô phỏng ≈ 26 phút thật                                                                      |
| Ngưỡng trễ $L$: thời gian chờ sự kiện đến trễ trước khi đóng một ngày mô phỏng (mục 3.1) | Thật → mô phỏng | $L_{\text{wall}} = 30$ giây thật, tức $L_{\text{event}} = \alpha \cdot 30\text{ s} = 191$ phút mô phỏng |
| Chu kỳ trigger, độ trễ đầu-cuối, thông lượng, thời gian lưu trên Kafka                   | Thật            | Không co giãn                                                                                           |

### 2.4. Biến đổi đặc trưng (Feature Engineering)

Đặc trưng được tính trên dữ liệu đã chuẩn hóa của từng nguồn (mục 3.1), gồm 14 đặc trưng tổng hợp [3] và một biến tỷ lệ số tiền, chia làm 3 nhóm. Nhóm 1 và 2 tính cho cả hai nguồn; nhóm 3 chỉ tính cho nguồn A, vì nguồn B không có mã terminal.

Mã giao dịch, mã khách hàng, mã terminal và thời điểm giao dịch không đưa thẳng vào mô hình; chúng chỉ dùng để tính các đặc trưng. Mọi trường còn lại của bản tin là đầu vào trực tiếp.

| Mô hình      | Đầu vào                                                                                                       |
| ------------ | ------------------------------------------------------------------------------------------------------------- |
| Nguồn A (16) | 1 trường của bản tin (số tiền) + 2 đặc trưng thời gian + 7 đặc trưng khách hàng + 6 đặc trưng terminal                |
| Nguồn B (24) | 15 trường của bản tin (18 trường ở mục 2.2 trừ 2 mã và thời điểm) + 2 đặc trưng thời gian + 7 đặc trưng khách hàng |

1. **Đặc trưng thời gian (2 biến)**, tính từ thời điểm giao dịch:

    - `TX_DURING_WEEKEND`: `1` nếu giao dịch vào thứ Bảy hoặc Chủ nhật, ngược lại `0`.
    - `TX_DURING_NIGHT`: `1` nếu giờ giao dịch $\le 6$ (từ 0:00 đến 6:59), ngược lại `0`.

2. **Hồ sơ chi tiêu của khách hàng (7 biến)**. Sáu biến đầu tính với $n \in \{1, 7, 30\}$ ngày, lấy ý tưởng từ khung RFM (Recency – Frequency – Monetary) [3] nhưng chỉ dùng tần suất và giá trị chi tiêu:

    - `CUSTOMER_ID_NB_TX_nDAY_WINDOW`: số giao dịch của khách trong cửa sổ $n$ ngày.
    - `CUSTOMER_ID_AVG_AMOUNT_nDAY_WINDOW`: tổng số tiền chia cho số giao dịch của khách trong cửa sổ $n$ ngày.
    - `CUSTOMER_ID_AMOUNT_RATIO_30DAY_WINDOW`: số tiền của giao dịch chia cho `CUSTOMER_ID_AVG_AMOUNT_30DAY_WINDOW`, cho biết giao dịch lớn gấp mấy lần mức chi quen thuộc của khách.

    **Cửa sổ khách hàng làm tròn theo giờ**: với giao dịch tại thời điểm $t$ thuộc giờ $h$, cửa sổ $n$ ngày gồm mọi giao dịch của khách từ đầu giờ $h - (24n - 1)$ đến $t$, **kể cả giao dịch hiện tại**. Làm tròn theo giờ để tính được đặc trưng từ các tổng hợp theo giờ (mục 3.4).

    Với nguồn B, thời điểm giao dịch là giá trị được gán (mục 2.2) và mỗi khách trung bình chỉ có ≈ 6 giao dịch trong cửa sổ 30 ngày. Vì vậy ba biến đếm và hai biến của cửa sổ 1 ngày gần như không mang tín hiệu; phần có ích là mức chi trung bình 30 ngày và biến tỷ lệ số tiền tính từ nó.

3. **Hồ sơ rủi ro của terminal (6 biến, chỉ nguồn A)**, với $n \in \{1, 7, 30\}$ ngày:

    - `TERMINAL_ID_NB_TX_nDAY_WINDOW`: số giao dịch tại terminal trong cửa sổ.
    - `TERMINAL_ID_RISK_nDAY_WINDOW`: tỷ lệ gian lận tại terminal trong cửa sổ:

    $$\text{TERMINAL\_ID\_RISK\_nDAY\_WINDOW} = \frac{\text{Số giao dịch gian lận tại terminal trong cửa sổ}}{\text{TERMINAL\_ID\_NB\_TX\_nDAY\_WINDOW}}$$

    (bằng 0 nếu terminal không có giao dịch nào trong cửa sổ).

    **Cửa sổ terminal dịch lùi theo độ trễ nhãn** [3]: cửa sổ chỉ gồm các giao dịch đã có đủ nhãn. Batch tính sẵn các biến cho giao dịch của ngày $X$ khi ngày $X - 2$ đóng (mục 3.2); lúc đó nhãn mới đủ cho giao dịch đến hết ngày $X - 2 - d$. Vì vậy cửa sổ $n$ ngày của terminal kết thúc ở ngày $X - (d + 2) = X - 9$, và chỉ dùng nhãn có `FEEDBACK_DATETIME` không muộn hơn ngày $X - 2$.

**Quy tắc nhất quán**: các định nghĩa trên được cài đặt trong **một module dùng chung**. Batch Layer dùng nó để tạo tập huấn luyện, Speed Layer dùng nó để chấm điểm, nên đặc trưng ở hai nơi có cùng ý nghĩa.

### 2.5. Phân tích dữ liệu

Dashboard thống kê hằng ngày theo 3 thuộc tính của nguồn B (mục 3.2, bước 6). Phân tích offline mở rộng ra mọi thuộc tính, trên toàn bộ 183 ngày kèm nhãn: `tools/analyze_data.py` đọc dữ liệu từng ngày của hai nguồn, cộng dồn theo từng (thuộc tính, giá trị) số giao dịch, số giao dịch gian lận, tổng tiền và tiền gian lận. Script chạy trên một máy trong ≈ 2 phút; bảng đầy đủ và 4 biểu đồ ở `reports/analysis/`. Chỉ số so sánh là **lift**: tỷ lệ gian lận của một nhóm chia cho tỷ lệ gian lận chung của nguồn; lift bằng 3 nghĩa là tỷ lệ gian lận của nhóm gấp 3 lần mức chung. Số tiền tính theo đơn vị tiền của từng bộ dữ liệu.

| Nguồn | Giao dịch  | Giao dịch gian lận | % giao dịch là gian lận | % tổng tiền là gian lận |
| ----- | ---------- | ------------------ | ----------------------- | ----------------------- |
| A     | 17.689.571 | 147.972            | 0,84%                   | 2,08%                   |
| B     | 15.000.000 | 735.224            | 4,90%                   | 20,79%                  |

Ở cả hai nguồn, phần tiền của giao dịch gian lận lớn hơn phần số lượng của chúng (B: 20,79% tổng tiền so với 4,90% số giao dịch), tức giao dịch gian lận có số tiền lớn hơn mức trung bình.

**Nguồn B** (biểu đồ `b_attributes.png`, `amount.png`):

- **Kênh thanh toán**: ba kênh không cần thẻ (`cnp_online`, `cnp_moto`, `manual_entry`) chiếm 30,15% số giao dịch nhưng ≈ 92% số giao dịch gian lận và ≈ 93% tiền gian lận; tỷ lệ gian lận 14,47–16,06%, so với 0,44–0,83% ở ba kênh có thẻ. Kết quả cùng hướng với tỷ trọng gian lận CNP ở mục 2.1.
- **Xác thực**: giao dịch có CVV sai (`cvv2_mismatch`) hoặc không cung cấp CVV (`not_provided`) chiếm ≈ 13% số giao dịch nhưng ≈ 86% số giao dịch gian lận, tỷ lệ gian lận 38,17% và 28,23%. Giao dịch không qua được bước xác thực 3-D Secure (`challenge_fail`) có tỷ lệ gian lận 37,99% (lift 7,75).
- **Môi trường truy cập**: giao dịch từ địa chỉ IP thuộc mạng Tor có tỷ lệ gian lận 58,76% (lift 11,99), từ proxy 27,98%, từ máy chủ trung tâm dữ liệu 23,46%; từ mạng gia đình (`residential`) 0,45%.
- **Tài khoản**: tài khoản đổi thông tin đăng nhập trong 24 giờ trước giao dịch có tỷ lệ gian lận 39,60% (lift 8,08). Khách vãng lai (`D_guest`) có tỷ lệ 12,08%, gấp 4,6 lần khách lâu năm (`A_established`, 2,61%).
- **Hành vi**: phiên giao dịch dưới 30 giây chiếm 7,10% số giao dịch nhưng 67,12% số giao dịch gian lận (tỷ lệ 46,34%). Khung giờ đêm 0–6 giờ (khung giờ gốc, mục 2.2) chiếm 11,20% số giao dịch và 53,66% số giao dịch gian lận.
- **Số tiền**: giao dịch từ 1.000 đến dưới 9.999 chiếm 1,96% số giao dịch nhưng 65,80% tiền gian lận (tỷ lệ 48,58%). Giao dịch dưới 25 có tỷ lệ gian lận 6,88%, cao hơn mọi khoảng từ 25 đến 250 (0,10–2,80%).
- **Dấu hiệu của dữ liệu tổng hợp**: số lần nhập sai trước khi thành công bằng 4, 6 hoặc 10 có tỷ lệ gian lận ≥ 99,99%, còn bằng 5 chỉ 0,50%; 2.287 giao dịch có số tiền đúng bằng 9.999, giá trị lớn nhất của cột, trong đó 95,80% là gian lận. Một số giá trị gần như quyết định nhãn, nên mô hình nguồn B đạt PR-AUC 0,986–0,988 (mục 6.2).

**Nguồn A** (biểu đồ `amount.png`, `a_terminals.png`, `a_daily.png`). Phân tích tìm lại đúng ba kịch bản gian lận của bộ mô phỏng (mục 2.2):

- **Số tiền**: giao dịch trên 220 chiếm 0,19% số giao dịch, đều là gian lận, và chiếm 23,08% số giao dịch gian lận, 62,86% tiền gian lận (kịch bản 1). Các khoảng dưới 220 có tỷ lệ 0,54–2,17%.
- **Terminal**: 43.681 trên 100.000 terminal có ít nhất một giao dịch gian lận; 1% terminal nhiều gian lận nhất chứa 25,01% số giao dịch gian lận, 5% chứa 65,88% (kịch bản 2). Mức tập trung này khớp với nhóm đặc trưng rủi ro terminal (mục 2.4). Theo khách, 10% khách nhiều gian lận nhất chứa 45,25% số giao dịch gian lận.
- **Theo ngày**: tỷ lệ gian lận tăng từ 0,10% ở ngày đầu lên khoảng 0,9% sau ≈ 4 tuần, rồi dao động quanh trung vị 0,88% (lớn nhất 0,96%). Terminal bị xâm nhập (gian lận trong 28 ngày) và khách bị lộ thẻ (14 ngày) tích lũy dần từ ngày đầu cho tới khi số mới bị chọn cân bằng với số hết hạn.

## 3. Kiến trúc dữ liệu lớn theo mô hình Lambda

Kiến trúc Lambda tách xử lý thành ba tầng: **Batch Layer** tính chính xác trên toàn bộ lịch sử nhưng chậm, **Speed Layer** xử lý dữ liệu mới tức thì, và **Serving Layer** hợp nhất kết quả của hai tầng kia để phục vụ truy vấn. Kafka (thu thập) và Data Lake trên S3 (lưu trữ gốc) là hai thành phần nền tảng mà các tầng dùng chung.

```
Hệ thống thẻ A ─┐
                ├─ Replay producer ──► Kafka: tx_a, tx_b, fraud_feedbacks
Hệ thống thẻ B ─┘                         │                      │
                                          ▼                      ▼
                          Speed Layer (Structured          3 truy vấn ghi
                          Streaming): chuẩn hóa,                 │
                          tính đặc trưng, chấm điểm ◄─┐ mô hình  ▼
                               │    ▲                 │    S3 (Parquet)
                               │    │ tra cứu         │      bronze: bản tin nguyên dạng
                     ghi điểm  │    │                 │      silver: giao dịch đã chuẩn hóa
                               │    │                 └───── gold:   đặc trưng, mô hình
                               │    │                            │          ▲
                               ▼    │                            ▼          │
                     Serving Layer (MongoDB) ◄──────────── Batch Layer (Spark, MLlib):
                               │                           chuẩn hóa, tổng hợp, đặc trưng,
                               ▼                           thống kê, mô hình
                           Dashboard
```

Toàn bộ lượt chạy kéo dài ≈ 11 giờ 30 phút thật, nên mọi thành phần phải tiếp tục được sau sự cố: bộ phát lại lưu vị trí đã phát, các truy vấn streaming dùng checkpoint của Spark (nơi Spark lưu vị trí đã đọc trên Kafka và các lô đã ghi xong, để khởi động lại thì làm tiếp), còn batch xử lý theo từng ngày mô phỏng nên chỉ cần chạy lại ngày bị lỗi.

**Bộ điều phối**: một script đơn giản chạy vòng lặp, đọc collection `meta` trong MongoDB (nơi lưu trạng thái điều phối, mục 3.4) để biết ngày mô phỏng nào đã đóng (mục 3.1) rồi chạy Tác vụ 1 (batch hàng ngày, mục 3.2) cho ngày đó; các ngày chạy lần lượt, ngày sau chỉ bắt đầu khi ngày trước xong. Từ ngày 27 (ngày mô phỏng thứ 28; trước đó chưa đủ dữ liệu có nhãn), cứ mỗi 7 ngày mô phỏng, sau khi Tác vụ 1 của ngày đó xong, bộ điều phối khởi chạy Tác vụ 2 (huấn luyện lại, mục 3.2); nếu lần trước chưa xong thì đợi lần đó xong, và chỉ chạy lần đến hạn mới nhất. Lần huấn luyện lỗi được chạy lại. `T_batch` (ngày mới nhất batch đã xử lý xong) và lần huấn luyện gần nhất đã xong được lưu trong `meta`, nên khi khởi động lại, bộ điều phối làm tiếp từ ngày chưa xử lý. Mỗi tác vụ là một ứng dụng Spark riêng (mục 5.2).

**Giai đoạn khởi động**: hệ thống bắt đầu với Data Lake và MongoDB rỗng, không nạp sẵn lịch sử. Mô hình đầu tiên chỉ có khi đủ dữ liệu có nhãn cho cách chia train/test ở mục 3.2, tức sau khi ngày 27 đóng (≈ 1,8 giờ thật). Trước đó Speed Layer vẫn tính đặc trưng và cập nhật tổng hợp nhưng chưa chấm điểm. Các mô hình đầu tiên yếu hơn, vì trong khoảng 37 ngày đầu cửa sổ 30 ngày của khách và cửa sổ terminal chưa đủ dữ liệu.

### 3.1. Thu thập và Lưu trữ gốc

#### a. Apache Kafka

- **Vai trò**: cổng tiếp nhận duy nhất cho ba luồng sự kiện: `tx_a`, `tx_b` (giao dịch của từng hệ thống thẻ, giữ nguyên định dạng nguồn) và `fraud_feedbacks` (nhãn).

- **Phân vùng**: mỗi topic chia thành 3 partition, mỗi partition là một dãy bản ghi ghi thêm riêng, giữ đúng thứ tự gửi. Hai topic giao dịch dùng mã khách làm message key, nên giao dịch của cùng một khách luôn vào cùng một partition theo đúng thứ tự gửi, và tải chia đều giữa các partition. Topic `fraud_feedbacks` dùng cặp (`SOURCE`, `TRANSACTION_ID`) làm key.

- **Bộ đệm**: khi Spark xử lý chậm hơn tốc độ đầu vào (ví dụ lúc cao điểm), sự kiện tích lại trên đĩa của Kafka. Spark đọc Kafka theo micro-batch (mỗi chu kỳ đọc phần bản ghi mới rồi xử lý như một lô) và giới hạn số bản ghi đọc mỗi micro-batch bằng `maxOffsetsPerTrigger`: Speed Layer tối đa 20.000 bản tin, mỗi truy vấn ghi bronze tối đa 2.000 bản tin cho mỗi giây của chu kỳ ghi. Mỗi partition giữ dữ liệu tối đa 7 ngày thật và 4 GiB, dài hơn toàn bộ lượt chạy (một lượt đầy đủ ghi ≈ 3,4 GB vào mỗi partition của `tx_b`, topic lớn nhất).

#### b. Data Lake trên S3

- **Vai trò**: vùng bronze là nguồn dữ liệu gốc (master dataset) của Batch Layer; hai vùng còn lại là dữ liệu dẫn xuất, luôn tính lại được từ bronze.

- **Ba vùng dữ liệu** [9], trong bucket `fraud-lake-<số tài khoản AWS>` (Spark truy cập qua S3A, `s3a://<bucket>/`), đều phân vùng theo ngày mô phỏng (`day=YYYY-MM-DD`):

| Vùng   | Thư mục                            | Nội dung                                                                                                               | Bên ghi               |
| ------ | ---------------------------------- | ---------------------------------------------------------------------------------------------------------------------- | --------------------- |
| bronze | `bronze/tx_a/`, `bronze/tx_b/`     | Bản tin giao dịch nguyên dạng của từng nguồn, theo ngày giao dịch                                                      | Truy vấn ghi từ Kafka |
| bronze | `bronze/fraud_labels/`             | Bản ghi nhãn, theo ngày của `FEEDBACK_DATETIME`                                                                        | Truy vấn ghi từ Kafka |
| silver | `silver/transactions/<nguồn>/`     | Giao dịch đã chuẩn hóa của từng nguồn (mục 3.1)                                                                        | Tác vụ 1 (mục 3.2)    |
| silver | `silver/quarantine/<nguồn>/`       | Bản tin không qua được kiểm tra, kèm lý do                                                                             | Tác vụ 1              |
| gold   | `gold/features/<nguồn>/`           | Mỗi giao dịch một dòng: `tx_id`, `event_time`, `customer_id` và toàn bộ đầu vào của mô hình (mục 2.4); không chứa nhãn | Tác vụ 1              |
| gold   | `gold/models/<nguồn>/<phiên bản>/` | Mô hình đã huấn luyện                                                                                                  | Tác vụ 2 (mục 3.2)    |

- **Ghi từ Kafka xuống bronze**: ba truy vấn Spark Structured Streaming riêng, mỗi truy vấn đọc một topic và ghi thêm (append) thành file **Parquet** nén **Snappy**. Mỗi truy vấn có checkpoint riêng trong `_checkpoints/` của bucket, nên mỗi bản ghi được ghi đúng một lần kể cả khi truy vấn khởi động lại. Mỗi lần ghi gom ít nhất một giờ mô phỏng và không dưới 30 giây thật, một task ghi cả micro-batch nên mỗi ngày có trong micro-batch thành đúng một file: ở $\alpha = 382$, mỗi topic có 8–9 file một ngày; chạy theo thời gian thật thì 24 file một ngày.

- **Lưu trữ bất biến**: file ở bronze chỉ ghi thêm, không sửa. Nhãn không được ghi đè vào bản ghi giao dịch mà nằm ở thư mục riêng, và được ghép theo `tx_id` khi cần (mục 3.2).

- **Khung chung của bảng silver**: mỗi nguồn một bảng; năm trường chung có cùng tên và kiểu ở cả hai nguồn, ngoài ra mỗi bảng giữ các trường riêng của nguồn đó.

| Trường                          | Nguồn | Ý nghĩa                                                                                     |
| ------------------------------- | ----- | ------------------------------------------------------------------------------------------- |
| `tx_id`                         | A, B  | Mã giao dịch, có tiền tố nguồn (`A:17013507`, `B:TXN_0_0000001`)                            |
| `source`                        | A, B  | `A` hoặc `B`                                                                                |
| `event_time`                    | A, B  | Thời điểm giao dịch, kiểu timestamp                                                         |
| `customer_id`                   | A, B  | Mã khách, có tiền tố nguồn (`A:20321`, `B:CUST_A_0016056`)                                  |
| `amount`                        | A, B  | Số tiền giao dịch                                                                           |
| `terminal_id`                   | A     | Mã terminal                                                                                 |
| 14 thuộc tính riêng của nguồn B | B     | Giữ nguyên tên (mục 2.2); cùng với `amount` là 15 trường đầu vào của mô hình nguồn B (mục 2.4) |

- **Chuẩn hóa về khung chung**: một module dùng chung, Batch Layer và Speed Layer cùng gọi, xử lý các khác biệt giữa hai nguồn:

| Khác biệt giữa hai nguồn                                                                                                  | Cách xử lý                                                                                                       |
| ------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| Tên và kiểu trường khác nhau (`TX_AMOUNT` và `transaction_amount`; mã dạng số nguyên và dạng chuỗi; thời gian dạng chuỗi) | Ánh xạ về tên và kiểu của khung chung                                                                            |
| Mã giao dịch và mã khách của hai nguồn có thể trùng nhau                                                                  | Thêm tiền tố nguồn vào mã                                                                                        |
| Bản ghi thiếu mã; thời gian thiếu hoặc sai định dạng; số tiền thiếu hoặc $\le 0$; thời gian nằm ngoài khoảng chạy         | Đưa vào `silver/quarantine/<nguồn>/`, đếm vào `daily_metrics` (mục 3.4)                                          |
| Bản ghi bị gửi lặp                                                                                                        | Giữ một bản cho mỗi `tx_id`                                                                                      |
| Nguồn A có terminal, nguồn B không; nguồn B có thêm 14 thuộc tính riêng                                                   | Đặc trưng terminal chỉ tính cho nguồn A; thuộc tính riêng của nguồn B đi thẳng vào mô hình của nguồn B (mục 2.4) |
| Tỷ lệ gian lận và tập đầu vào khác nhau                                                                                   | Mỗi nguồn một mô hình, đánh giá riêng (mục 4.1)                                                                  |

- **Mốc của topic giao dịch** [10]: sau mỗi micro-batch đã ghi xong, truy vấn ghi bronze của `tx_a` và của `tx_b` lưu vào collection `meta` thời điểm giao dịch nhỏ nhất trong micro-batch đó. Mốc chỉ tăng: micro-batch chứa giao dịch cũ hơn mốc hiện tại (giao dịch đến muộn, hoặc phần tồn trên Kafka khi truy vấn chạy chậm) không đẩy mốc lên. Truy vấn ngừng chạy thì mốc đứng yên.

- **Thời điểm đóng ngày**: ngày $D$ đóng khi mốc của cả `tx_a` và `tx_b` vượt quá cuối ngày $D$ cộng $L_{\text{event}}$ (191 phút mô phỏng, tức 30 giây thật chờ giao dịch đến trễ). Topic `fraud_feedbacks` không tham gia: batch dùng các nhãn đã có trong bronze lúc nó chạy. Giao dịch đến sau khi ngày $D$ đóng vẫn nằm trong bronze, nhưng không vào bảng silver, kết quả tổng hợp và bảng đặc trưng của ngày $D$; Tác vụ 1 của ngày $D + 1$ đếm chúng vào `daily_metrics`. Ngày cuối của một lượt phát lại không đóng, vì sau nó không còn giao dịch nào.

### 3.2. Batch Layer (Spark và Spark MLlib)

- **Công nghệ**: PySpark (Spark SQL) và Spark MLlib. Các collection MongoDB nhắc tới trong mục này và mục 3.3 được mô tả ở mục 3.4.

- **Tác vụ 1, chạy mỗi khi ngày mô phỏng $D$ đóng lại** (mỗi ≈ 3,8 phút thật). Bước 1 tính sẵn đặc trưng cho ngày $D + 2$ nên phải xong trước khi ngày đó bắt đầu, tức trong khoảng 3,3 phút thật kể từ khi ngày $D$ đóng; cả tác vụ phải xong trong ≈ 3,8 phút thật để tác vụ của ngày sau không phải chờ:

  1. **Đặc trưng terminal cho ngày $D + 2$** (nguồn A): đọc giao dịch 30 ngày tính đến hết ngày $D - 7$ cùng các nhãn đã có, tính 6 biến terminal (mục 2.4) và ghi vào `terminal_features` với khóa (`terminal_id`, ngày $D + 2$). Bước này chỉ cần silver của các ngày đã xử lý trước đó nên chạy đầu tiên.
  2. **Chuẩn hóa ngày $D$**: đọc phân vùng `day=D` của `bronze/tx_a` và `bronze/tx_b`, đưa từng nguồn về khung chung theo các quy tắc ở mục 3.1, ghi bản ghi hợp lệ vào `silver/transactions/<nguồn>/day=D` và bản ghi lỗi vào `silver/quarantine/<nguồn>/day=D`. Các bước sau đọc từ silver.
  3. **Tổng hợp khách hàng theo giờ của ngày $D$** (cả hai nguồn): nhóm theo (`customer_id`, giờ), tính số giao dịch và tổng số tiền, rồi ghi vào collection `customer_hourly_batch` của ngày $D$.
  4. **Tính và lưu đặc trưng của ngày $D$** (cả hai nguồn): tính đặc trưng cho các giao dịch của ngày $D$ bằng module dùng chung; trong chính giờ của giao dịch, chỉ tính các giao dịch không muộn hơn nó (đúng cửa sổ ở mục 2.4). Kết quả ghi vào `gold/features/<nguồn>/day=D` (ghi đè đúng phân vùng này, nên chạy lại không bị trùng). Bảng này là đầu vào của Tác vụ 2.
  5. **Kiểm tra nhất quán đặc trưng**: so các đặc trưng vừa tính với đặc trưng Speed Layer đã lưu trong `scored_transactions`, rồi ghi tỷ lệ giao dịch bị lệch vào `daily_metrics` (mục 4.2).
  6. **Thống kê ngày $D$**: đếm số giao dịch và cộng số tiền theo nguồn; với nguồn B thêm theo ngành hàng (`merchant_category`), kênh thanh toán (`card_present_cnp`) và kết quả xác thực (`three_ds_auth_result`). Ghi vào collection `daily_stats`. Nhãn của ngày $D - 7$ lúc này đã đủ, nên bổ sung số giao dịch gian lận của ngày $D - 7$ theo cùng các chiều.
  7. Đặt `T_batch = D` và dọn dữ liệu cũ theo đúng thứ tự ở mục 3.4.

- **Tác vụ 2, chạy mỗi 7 ngày mô phỏng kể từ ngày 27**, chạy song song và không chặn Tác vụ 1. Không đặt hạn: lần nào chạy lâu thì cứ chạy tiếp, xong thì xuất bản mô hình, lần kế tiếp bắt đầu ngay sau đó. Các bước sau làm cho từng nguồn:

  1. **Đọc đặc trưng và ghép nhãn**: đọc `gold/features/<nguồn>` của các ngày cần dùng, Left Join với `bronze/fraud_labels` theo `tx_id` (ở bản ghi nhãn, `tx_id` được dựng từ `SOURCE` và `TRANSACTION_ID` theo quy tắc tiền tố ở mục 3.1), chỉ lấy giao dịch đã qua độ trễ 7 ngày (đã có đủ nhãn). Giao dịch không có nhãn phản hồi được gán `TX_FRAUD = 0`.
  2. **Chia tập theo thời gian** [4]: tập kiểm tra là 7 ngày gần nhất có đủ nhãn; bỏ trống 7 ngày trước đó (bằng độ trễ nhãn); tập huấn luyện là tối đa $W = 60$ ngày ngay trước khoảng trống. Lượt thử ngắn đặt biến môi trường `TRAIN_FIRST_DAY=8`, `TEST_DAYS=1`, `TRAIN_GAP_DAYS=0`: khi ngày 8 đóng, mô hình học trên ngày 0 và kiểm tra trên ngày 1.
  3. **Huấn luyện**: `VectorAssembler` → `RandomForestClassifier` (50 cây, độ sâu tối đa 10). Mô hình của nguồn B có thêm `StringIndexer` ở đầu để đổi các thuộc tính dạng chữ thành số; giá trị chưa gặp lúc huấn luyện được xếp vào một chỉ số riêng.
  4. **Đánh giá** trên tập kiểm tra bằng các chỉ số ở mục 4.1.
  5. **Xuất bản**: ghi `PipelineModel` lên `gold/models/<nguồn>/<phiên bản>/` (phiên bản đặt theo ngày huấn luyện, vd `day027`), rồi ghi phiên bản mới cùng kết quả đánh giá và thời gian chạy của nó vào collection `meta`, và đặt nó làm phiên bản hiện hành của nguồn đó. Speed Layer thấy phiên bản mới thì nạp lại; trong lúc huấn luyện, Speed Layer tiếp tục dùng mô hình cũ.

### 3.3. Speed Layer (Spark Structured Streaming)

- **Công nghệ**: Apache Spark Structured Streaming, một truy vấn đọc cả hai topic `tx_a` và `tx_b`, chế độ micro-batch với `trigger(processingTime='1 second')`. Truy vấn này chạy chung một driver với ba truy vấn ghi bronze (mục 3.1).

- **Xử lý mỗi micro-batch** (trong `foreachBatch`):

  1. Đưa bản tin của hai nguồn về khung chung bằng module chuẩn hóa (mục 3.1); bản ghi không hợp lệ không được chấm điểm. Bản tin lặp (bộ phát chạy lại thì gửi lại các sự kiện chưa kịp lưu tiến độ) bị bỏ: trùng `tx_id` trong micro-batch chỉ giữ một, giao dịch đã có trong `scored_transactions` từ micro-batch trước thì giữ kết quả cũ, không chấm và không cộng lại ở bước 6. Mỗi nguồn đọc `T_batch` từ `meta` **một lần** và dùng đúng giá trị đó cho mọi tra cứu của nguồn đó trong micro-batch. Tính `TX_DURING_WEEKEND`, `TX_DURING_NIGHT` từ `event_time`.
  2. **Đặc trưng khách hàng** (cả hai nguồn): đọc các tổng hợp theo giờ của những khách có mặt trong micro-batch từ Serving Layer (theo quy tắc hợp nhất ở mục 3.4; collection của các ngày trong cửa sổ được đọc song song, phần của Batch đọc bằng index phủ (`customer_id`, giờ, `nb_tx`, `sum_amount`) nên MongoDB trả kết quả từ index mà không đọc document; document nào đã được chính micro-batch này cộng ở bước 6 thì trừ phần đó ra). Mỗi task đọc tổng hợp giờ cho các khách của partition mình và gộp theo cửa sổ ngay khi đọc từng collection: với mỗi giờ $h$ có giao dịch của khách trong micro-batch, các mốc $h - (24n - 1)$ của cửa sổ $n$ ngày chia trục thời gian thành các khoảng, và mọi tổng hợp giờ nằm trong cùng những cửa sổ được cộng thành một dòng. Tổng trong từng cửa sổ không đổi, còn mỗi khách có một giờ giao dịch chỉ còn tối đa 3 dòng thay vì một dòng cho mỗi giờ có giao dịch trong 30 ngày. Sau đó cộng thêm các giao dịch của cùng khách trong chính micro-batch này có thời điểm không muộn hơn giao dịch đang xét, rồi tính 7 biến theo mục 2.4. Task tính 7 biến bằng Python (`customer_feature_rows` trong module đặc trưng) theo cùng định nghĩa với hàm Spark mà Batch Layer dùng; Tác vụ 1 đo tỷ lệ lệch đặc trưng giữa hai bên mỗi ngày (mục 4.2d).
  3. **Đặc trưng terminal** (nguồn A): tra `terminal_features` theo (`terminal_id`, ngày của giao dịch); không có bản ghi thì cả 6 biến bằng 0.
  4. **Chấm điểm** mỗi giao dịch bằng `PipelineModel` hiện hành của nguồn tương ứng. Điểm rủi ro (`risk_score`) là xác suất của lớp gian lận, lấy từ cột `probability` mà Spark MLlib trả về. Khi nguồn đó chưa có mô hình nào (giai đoạn khởi động, mục 3), `risk_score` để trống.
  5. Ghi giao dịch cùng các đặc trưng đã tính và `risk_score` vào `scored_transactions` bằng `upsert` theo `tx_id`, nên chạy lại cùng micro-batch không tạo bản ghi trùng.
  6. Gom các giao dịch của micro-batch theo (`customer_id`, giờ), rồi với mỗi khóa thực hiện **một** lệnh `$inc` vào collection `customer_hourly_speed` của ngày chứa giờ đó. Mỗi document lưu `last_batch_id` (mã micro-batch đã cộng gần nhất) cùng phần micro-batch đó đã cộng (`batch_nb`, `batch_sum`), và chỉ được cộng khi mã micro-batch hiện tại lớn hơn. Driver dừng sau bước này nhưng trước khi Spark ghi nhận micro-batch thì micro-batch chạy lại: lệnh `$inc` không cộng trùng, và bước 2 trừ phần đã cộng nên đặc trưng giống lần chạy đầu.

  Các micro-batch chạy tuần tự, nên khi micro-batch sau bắt đầu, tổng hợp của micro-batch trước đã nằm sẵn trong `customer_hourly_speed`.

- **Thực thi**: mỗi micro-batch được chia theo mã khách thành số partition bằng tổng số core của các executor (mỗi partition là một phần dữ liệu do một task xử lý). Giao dịch chỉ được chia theo mã khách một lần, ngay sau khi đưa về khung chung; mọi bước sau chạy trên chính các partition đó. Mỗi task làm bước 1–3 cho phần dữ liệu của mình trong một hàm `mapInArrow` (hàm Python nhận và trả các lô dữ liệu dạng cột Apache Arrow): bỏ giao dịch đã chấm, đọc và gộp tổng hợp giờ, tính đặc trưng khách hàng, tra đặc trưng terminal. Spark chấm điểm (bước 4) trên các partition đó, rồi mỗi task ghi bước 5, bước 6 cho các khách của mình, nên mỗi (khách, giờ) chỉ có một lệnh `$inc`. Kế hoạch truy vấn của mỗi micro-batch chỉ gồm vài phép biến đổi, nên driver dựng kế hoạch nhanh; driver gom số liệu đo của từng partition. Phiên Spark của truy vấn tắt AQE (Adaptive Query Execution, đổi kế hoạch truy vấn giữa chừng theo kích thước dữ liệu thật) để số partition giữ đúng như đặt, và tắt whole-stage codegen (sinh và biên dịch mã Java cho từng kế hoạch, tốn hơn phần tính toán tiết kiệm được với vài nghìn bản ghi). Hai nguồn A và B của cùng micro-batch được xử lý song song trên hai luồng của driver, vì phần lớn thời gian mỗi nguồn là chờ các job trên executor. Mọi phiên Spark tắt việc ghi vị trí dòng code Python vào từng lệnh gọi DataFrame (`spark.python.sql.dataFrameDebugging.enabled = false`). Checkpoint streaming trên S3 ghi thẳng vào file đích (`AbortableStreamBasedCheckpointFileManager`).

- **Giao dịch đến trễ**: trạng thái theo khách hàng nằm trong MongoDB, Spark không giữ trạng thái nào. Giao dịch đến trễ vẫn được chấm điểm và cộng vào đúng giờ của nó.

- **Độ trễ mục tiêu**: 1–2 giây từ Kafka đến lúc có điểm, đo theo mục 4.2b; kết quả đo ở mục 4.3.

### 3.4. Serving Layer (MongoDB)

- **Lựa chọn công nghệ**: MongoDB lưu document JSON linh hoạt, hỗ trợ index phụ, hỗ trợ `upsert` và cập nhật nguyên tử trên từng document (cần cho bước 6 ở mục 3.3), và chạy thành replica set 3 thành viên trên Kubernetes (mục 5.2).

- **Các collection**:

| Collection              | Bên ghi                                  | Khóa                                                                                     | Nội dung                                                                                                                                                                                              | Dọn dẹp                                                                    |
| ----------------------- | ---------------------------------------- | ---------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| `customer_hourly_batch` | Batch                                    | (`customer_id`, giờ)                                                                     | `nb_tx`, `sum_amount` của các ngày đã đóng, cho khách của cả hai nguồn                                                                                                                                | Xóa collection của các ngày cũ hơn 30 ngày                                 |
| `customer_hourly_speed` | Speed                                    | (`customer_id`, giờ)                                                                     | `nb_tx`, `sum_amount`, `last_batch_id`, `batch_nb`, `batch_sum` của các ngày batch chưa xử lý                                                                                                         | Khi batch xử lý xong ngày $D$, xóa collection của mọi ngày $\le D - 1$     |
| `terminal_features`     | Batch                                    | (`terminal_id`, ngày)                                                                    | 6 biến terminal (nguồn A)                                                                                                                                                                             | Xóa các ngày đã qua                                                        |
| `scored_transactions`   | Speed                                    | `tx_id` (thêm index phụ trên `event_time` để batch đọc theo ngày)                        | Các trường silver của nguồn tương ứng (mục 3.1), đặc trưng đã tính, `risk_score`, phiên bản mô hình, thời điểm vào Kafka (`kafka_ts`), thời điểm chấm điểm (`scored_at`), mã micro-batch              | TTL Index trên `scored_at`, `expireAfterSeconds = 678` (≈ 3 ngày mô phỏng) |
| `daily_metrics`         | Batch                                    | (ngày, nguồn)                                                                            | Số bản ghi ở bronze, silver, quarantine, số bản ghi lặp bị loại và số giao dịch đến sau khi ngày đã đóng; tỷ lệ lệch đặc trưng giữa Speed và Batch cùng số giao dịch được so; thời gian chạy Tác vụ 1 | Giữ toàn bộ                                                                |
| `daily_stats`           | Batch                                    | (ngày, nguồn, chiều, giá trị), ví dụ (2018-05-20, B, `merchant_category`, `electronics`) | Số giao dịch, tổng số tiền, số giao dịch gian lận (bổ sung sau 7 ngày)                                                                                                                                | Giữ toàn bộ                                                                |
| `stream_progress`       | Truy vấn streaming                       | (tên truy vấn, số micro-batch)                                                           | Tiến trình từng micro-batch: số bản ghi, Input Rate, Processing Rate, consumer lag, thời gian từng pha, bộ nhớ driver (mục 4.2)                                                                       | TTL Index trên thời điểm ghi, 30 ngày thật                                 |
| `speed_latency`         | Speed                                    | (số micro-batch, nguồn)                                                                  | Số giao dịch theo từng ô độ trễ đầu-cuối, thời gian từng bước xử lý (mục 4.2)                                                                                                                         | TTL Index trên thời điểm ghi, 30 ngày thật                                 |
| `meta`                  | Batch, truy vấn ghi bronze, bộ điều phối | —                                                                                        | `T_batch` (ngày mới nhất batch đã xử lý), mốc của `tx_a` và `tx_b` (mục 3.1), lần huấn luyện gần nhất đã xong, phiên bản mô hình hiện hành của từng nguồn, kết quả đánh giá của từng phiên bản        | —                                                                          |

  Mỗi document là một bản ghi JSON, ví dụ một giao dịch đã chấm điểm trong `scored_transactions`, hoặc tổng hợp của một khách trong một giờ trong `customer_hourly_batch`.

  **Dọn dẹp**: `scored_transactions` dùng **TTL Index**: MongoDB tự xóa document khi `scored_at` đã qua 678 giây thật (≈ 3 ngày mô phỏng), đủ lâu để Dashboard và bước kiểm tra nhất quán của Tác vụ 1 (mục 3.2) còn đọc được. Ba collection tổng hợp và đặc trưng do Batch Layer xóa theo ngày mô phỏng như trong bảng.

- **Tổng hợp theo giờ**: mỗi document của `customer_hourly_batch` và `customer_hourly_speed` là số giao dịch và tổng số tiền của một khách trong một giờ mô phỏng. Mỗi ngày mô phỏng có một collection riêng, tên gồm tên trong bảng trên và ngày, vd `customer_hourly_batch_2018-09-23`; dọn dẹp xóa nguyên collection của ngày cũ. Ví dụ các document của một khách:

| `customer_id` | giờ | `nb_tx` | `sum_amount` |
|---|---|---|---|
| A:20321 | 2018-09-23 04h | 1 | 30,73 |
| A:20321 | 2018-09-23 13h | 1 | 81,77 |
| A:20321 | 2018-09-23 15h | 1 | 45,30 |
| A:20321 | 2018-09-23 23h | 1 | 52,47 |

  Để tính đặc trưng $n$ ngày, lấy các document của khách trong cửa sổ (mục 2.4) rồi cộng lại: `NB_TX` là tổng `nb_tx`, `AVG_AMOUNT` là tổng `sum_amount` chia tổng `nb_tx`. Khách của nguồn A trung bình có 2 giao dịch mỗi ngày (khách của nguồn B ít hơn nhiều), nên cửa sổ 30 ngày của một khách trung bình có khoảng 60 document khác rỗng.

- **Quy tắc hợp nhất Batch và Speed**: với mỗi giờ trong cửa sổ, nếu ngày của giờ đó $\le$ `T_batch` thì lấy từ `customer_hourly_batch`, ngược lại lấy từ `customer_hourly_speed`. Hai nguồn không bao giờ cùng phụ trách một ngày, nên không có giao dịch nào bị đếm hai lần.

- **Thứ tự cập nhật khi batch xử lý xong ngày $D$**: (1) ghi tổng hợp của ngày $D$ vào collection `customer_hourly_batch` của ngày đó; (2) đặt `T_batch = D`; (3) xóa collection `customer_hourly_speed` của mọi ngày $\le D - 1$. Ngày $D$ được giữ thêm một ngày mô phỏng, vì micro-batch đang chạy dở có thể vẫn dùng `T_batch = D - 1` và còn đọc ngày $D$ từ `customer_hourly_speed`.

- **Dashboard**:

  - Danh sách thẻ nghi vấn, riêng cho từng nguồn: với mỗi ngày mô phỏng trong 3 ngày gần nhất (thời gian `scored_transactions` còn giữ), gom `scored_transactions` theo `customer_id`, điểm của thẻ là `risk_score` cao nhất trong ngày, rồi hiển thị $k$ thẻ có điểm cao nhất cho điều tra viên.
  - Biểu đồ từ `daily_stats`: lượng giao dịch, giá trị giao dịch và tỷ lệ gian lận theo ngày, theo nguồn, và (với nguồn B) theo ngành hàng, kênh thanh toán, kết quả xác thực.
  - Vận hành: phân vị độ trễ đầu-cuối từ `speed_latency`, thông lượng và consumer lag từ `stream_progress`, bảng `daily_metrics`, và kết quả đánh giá các phiên bản mô hình trong `meta`.

## 4. Phương pháp và Chỉ số Đánh giá Hệ thống

Hệ thống được đánh giá trên hai phương diện độc lập: **chất lượng mô hình phát hiện gian lận** và **hiệu năng vận hành của hạ tầng**.

### 4.1. Chỉ số đánh giá mô hình

Dữ liệu mất cân bằng nặng (gian lận ≈ 0,84% ở nguồn A, 4,90% ở nguồn B), nên _Accuracy_ không có ý nghĩa: với nguồn A, một mô hình dự đoán mọi giao dịch là hợp pháp vẫn đạt ≈ 99,16% Accuracy nhưng không phát hiện được gian lận nào. _ROC-AUC_ cũng dễ cho kết quả đẹp giả tạo, vì số mẫu âm tính thật ($TN$) rất lớn làm tỷ lệ báo động giả ($FPR$) trông nhỏ [5].

Các chỉ số dưới đây được tính trên tập kiểm tra mỗi lần huấn luyện lại (mục 3.2). Mỗi nguồn có mô hình riêng nên mọi chỉ số được tính riêng cho từng nguồn. Đồ án dùng 2 chỉ số:

#### a. PR-AUC (Area Under the Precision-Recall Curve)

- **Định nghĩa**: diện tích dưới đường cong Precision–Recall khi quét qua mọi ngưỡng xác suất. Chỉ số này không phụ thuộc vào một ngưỡng cụ thể.
  $$\text{Precision} = \frac{TP}{TP + FP}, \quad \text{Recall} = \frac{TP}{TP + FN}$$
  Precision là tỷ lệ giao dịch gian lận thật trong số giao dịch bị cảnh báo; Recall là tỷ lệ giao dịch gian lận bị phát hiện trong tổng số giao dịch gian lận.
- **Lý do chọn**: công thức không chứa $TN$, nên chỉ số tập trung vào lớp thiểu số (gian lận) [5]. Tính bằng `BinaryClassificationEvaluator` của Spark MLlib với `metricName="areaUnderPR"`.

#### b. Card Precision@$k$ ($CP@k$)

- **Ý nghĩa nghiệp vụ** [6]: đội điều tra chỉ kiểm tra được tối đa $k$ thẻ mỗi ngày (đồ án chọn $k = 100$ cho mỗi nguồn). Nhiều giao dịch đáng ngờ của cùng một thẻ trong ngày chỉ tính là một thẻ (`customer_id`).
- **Cách tính**, cho từng ngày của tập kiểm tra:
  1. Gom giao dịch trong ngày theo `customer_id`; điểm của thẻ là xác suất rủi ro cao nhất trong các giao dịch của thẻ.
  2. Sắp xếp giảm dần theo điểm và lấy $k$ thẻ đầu.
  3. Tính:
     $$CP@k = \frac{\text{Số thẻ có ít nhất một giao dịch gian lận trong ngày, nằm trong Top } k}{k}$$

  $CP@k$ của tập kiểm tra là trung bình qua các ngày.
- **Ý nghĩa**: đo trực tiếp hiệu quả công việc của điều tra viên, tránh tình trạng quá tải vì cảnh báo giả (_Alert Fatigue_).

---

### 4.2. Chỉ số đánh giá hiệu năng hạ tầng

#### a. Thông lượng xử lý dòng

- **Định nghĩa**: so sánh tốc độ đọc từ Kafka (**Input Rate**, giao dịch/giây) với tốc độ xử lý của Speed Layer (**Processing Rate**), lấy từ thông tin tiến trình của mỗi micro-batch (`inputRowsPerSecond`, `processedRowsPerSecond`). Consumer lag là số bản ghi đã vào Kafka mà truy vấn chưa đọc, lấy từ chỉ số `maxOffsetsBehindLatest` của nguồn Kafka (lớn nhất qua các partition).
- **Cách đo**: sau mỗi micro-batch, mỗi truy vấn streaming ghi một document vào collection `stream_progress` (tên truy vấn, số micro-batch, thời điểm, số bản ghi, hai tốc độ trên, consumer lag). Document kèm thời gian từng pha của micro-batch do Spark đo (`durationMs`: lấy offset, ghi nhật ký offset, chạy micro-batch, ghi commit) và bộ nhớ của driver: heap đang dùng và đã cấp của JVM, tổng thời gian GC, RSS của tiến trình JVM và tiến trình Python.
- **Tải dự kiến**: ≈ 790 giao dịch/giây trung bình, ≈ 1.246 giao dịch/giây lúc cao điểm, tính cả hai nguồn (mục 2.3).
- **Tiêu chí đạt**: trung bình qua cả lượt chạy, Processing Rate ≥ Input Rate. Lúc cao điểm, độ trễ tiêu thụ trên Kafka (consumer lag) có thể tăng nhưng phải giảm về gần 0 sau cao điểm, và không mất bản ghi nào.

#### b. Độ trễ đầu-cuối (End-to-End Latency)

- **Định nghĩa**: thời gian thật từ lúc giao dịch được ghi vào Kafka đến lúc điểm rủi ro được ghi vào `scored_transactions`:
  $$L_{\text{e2e}} = T_{\text{scored}} - T_{\text{Kafka}}$$
  trong đó $T_{\text{Kafka}}$ là timestamp của bản ghi Kafka. Cả hai giá trị được lưu trong mỗi document của `scored_transactions`.
- **Cách đo**: `scored_transactions` chỉ giữ giao dịch trong ít phút gần nhất (TTL), nên mỗi micro-batch của Speed Layer ghi thêm vào collection `speed_latency` số giao dịch theo từng ô độ trễ rộng 0,1 giây. Cộng các ô qua cả lượt chạy cho phân vị p50, p95, p99 với sai số không quá 0,1 giây. Document kèm thời gian từng bước của nguồn đó (driver dựng kế hoạch truy vấn; chạy job trên executor; trong job, thời gian lâu nhất qua các task của bước ghi `scored_transactions` và bước `$inc`), số partition, số giao dịch lặp đã chấm từ micro-batch trước, số khách, số document tổng hợp giờ đã đọc và số dòng còn lại sau khi gộp theo cửa sổ.
- **Tiêu chí đạt**: phân vị p95 và p99 của $L_{\text{e2e}}$ duy trì quanh **1–2 giây** (tương ứng chu kỳ trigger).

#### c. Thời gian chạy của Batch Layer

- **Định nghĩa**: thời gian thật của mỗi lần chạy Tác vụ 1 và Tác vụ 2 (mục 3.2).
- **Cách đo**: Tác vụ 1 ghi vào document của từng nguồn trong `daily_metrics` thời gian từ lúc bắt đầu tác vụ tới lúc xong nguồn đó; nguồn B xử lý sau nên document của nó gần bằng cả tác vụ, chỉ thiếu bước đếm giao dịch đến sau của nguồn B và bước dọn dẹp. Cả hai document có thêm thời gian từng bước của tác vụ (`steps`). Tác vụ 2 ghi thời gian chạy vào kết quả đánh giá của phiên bản mô hình trong `meta`, cùng số dòng của tập huấn luyện.
- **Tiêu chí đạt**: bước 1 của Tác vụ 1 xong trong dưới ≈ 3,3 phút thật kể từ khi ngày $D$ đóng (trước khi ngày $D + 2$ bắt đầu) và cả Tác vụ 1 xong trong dưới ≈ 3,8 phút thật (mục 3.2), tính cả thời gian khởi động pod mà bộ điều phối ghi trong log của nó; Tác vụ 2 không đặt hạn, chỉ ghi lại thời gian chạy theo kích thước tập huấn luyện.

#### d. Độ nhất quán đặc trưng giữa Speed và Batch

- **Định nghĩa**: tỷ lệ giao dịch trong ngày có ít nhất một đặc trưng do Speed Layer tính khác với giá trị Batch Layer tính từ Data Lake và lưu trong `gold/features` (bước kiểm tra ở mục 3.2), cho phép sai số làm tròn số thực. Tính riêng cho từng nguồn.
- **Tiêu chí đạt**: gần 0. Độ lệch hợp lệ duy nhất đến từ các giao dịch đến sau khi ngày đã đóng (mục 3.1), vốn rất hiếm khi phát lại theo đúng thứ tự thời gian.

#### e. Chất lượng tích hợp dữ liệu

- **Định nghĩa**: với mỗi ngày và mỗi nguồn, đếm số bản ghi ở bronze, số bản ghi vào silver, số bản ghi vào quarantine, số bản ghi lặp bị loại, và số giao dịch vào bronze sau khi ngày đã đóng (đếm khi Tác vụ 1 của ngày sau chạy).
- **Tiêu chí đạt**: bronze = silver + quarantine + lặp, tức không bản ghi nào biến mất khi chuẩn hóa; số giao dịch đến sau khi ngày đã đóng bằng 0 khi phát lại theo đúng thứ tự thời gian.

### 4.3. Kết quả

Kết quả lấy từ phần lượt chạy cuối (mục 6.2) chạy phiên bản v0.3.9 của Speed Layer: từ 02:04:51 UTC ngày 2026-12-14, khi Speed Layer đã hồi phục sau lần triển khai v0.3.9, tới hết lượt. Phần này gồm ngày mô phỏng 154–182 ở Speed Layer, Tác vụ 1 của ngày 154–181 và 4 phiên bản mô hình mỗi nguồn (`day160`, `day167`, `day174`, `day181`); trong khoảng này có 5 lỗi: SP3, L7, SP4, SP5, R1 (bảng lỗi ở mục 6.2). Số liệu đầy đủ ở `reports/final-run/v0.3.9/report.md`.

| Chỉ số                     | Tiêu chí đạt                                                                         | Kết quả                                                                                    | Đạt       |
| -------------------------- | ------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------ | --------- |
| PR-AUC (4.1a)              | –                                                                                    | A 0,594–0,614; B 0,987–0,988                                                               | –         |
| CP@100 (4.1b)              | –                                                                                    | A 0,967–0,989; B 1                                                                         | –         |
| Thông lượng (4.2a)         | Processing Rate ≥ Input Rate                                                         | Processing Rate 767 giao dịch/giây, Input Rate 708 giao dịch/giây                          | Đạt       |
| Consumer lag (4.2a)        | Về gần 0 sau cao điểm                                                                | Trung vị 0 bản tin, lớn nhất 11.310 bản tin (lúc L7)                                       | Đạt       |
| Không mất bản ghi (4.2a)   | 0 bản ghi mất                                                                        | Thiếu 45 giao dịch ở 5 trên 56 (nguồn, ngày)                                               | Không đạt |
| Độ trễ đầu-cuối (4.2b)     | p95, p99 quanh 1–2 giây                                                              | p50 / p95 / p99 = 1,6 / 2,6 / 3,2 giây, không tính các khoảng hồi phục sau lỗi             | Không đạt |
| Tác vụ 1 (4.2c)            | Cả tác vụ dưới 226 giây; đặc trưng terminal sẵn sàng dưới 196 giây sau khi ngày đóng | Cả tác vụ 157–193 giây; đặc trưng terminal sẵn sàng sau 86–105 giây                        | Đạt       |
| Tác vụ 2 (4.2c)            | –                                                                                    | A 370–421 giây (≈ 5,8 triệu dòng huấn luyện); B 478–547 giây (≈ 4,9 triệu dòng huấn luyện) | –         |
| Nhất quán đặc trưng (4.2d) | Gần 0                                                                                | 0 ở mọi (ngày, nguồn) đã so; 4 ngày của nguồn B không còn giao dịch để so                  | Đạt       |
| Chất lượng tích hợp (4.2e) | bronze = silver + quarantine + lặp; 0 giao dịch đến sau khi ngày đóng                | Đúng ở cả 56 (ngày, nguồn); 0 giao dịch đến sau khi ngày đóng                              | Đạt       |

**Mô hình.** Mỗi phiên bản huấn luyện trên ≈ 5,8 triệu dòng (A) và ≈ 4,9 triệu dòng (B), kiểm tra trên ≈ 676 nghìn dòng (A) và ≈ 574 nghìn dòng (B). Một mô hình chấm điểm ngẫu nhiên có PR-AUC bằng tỷ lệ gian lận: 0,0084 ở A, 0,049 ở B. CP@100 = 1 ở B nghĩa là mỗi ngày của tập kiểm tra, cả 100 thẻ có điểm cao nhất đều có giao dịch gian lận.

**Thông lượng.** Speed Layer xử lý 5.186.912 giao dịch trong 4.833 micro-batch có dữ liệu, trong 7.331 giây thật. Năng lực tối đa tính trên 8 micro-batch đọc phần tồn trên Kafka (từ 5.000 bản tin trở lên) là 3.224 giao dịch/giây, bằng 2,6 lần tải cao điểm 1.246 giao dịch/giây (mục 2.3).

**Mất bản ghi.** 34 giao dịch ở 4 (nguồn, ngày) bị thiếu vì được phát lúc broker Kafka trên máy của L7 dừng hoặc gia nhập lại, khi bộ phát lại của lượt này bỏ qua bản tin gửi lỗi (mục 6.2). 11 giao dịch còn lại (B, 2018-09-28) thiếu ở R1. Số bản ghi nhãn ở bronze khớp số giao dịch gian lận 7 ngày trước ở 20 trên 22 ngày; 2 ngày còn lại thừa 5 và 2 bản ghi do máy phát gửi lại sau khi chạy lại, Tác vụ 2 gộp nhãn theo `tx_id` nên không đếm trùng.

**Độ trễ.** Không tính các khoảng hồi phục: trong các giờ mô phỏng nhiều giao dịch nhất (11–15 giờ), p95 ≤ 2,9 giây, p99 ≤ 4,7 giây; độ trễ lớn nhất là 9,2 giây. p95 và p99 vượt cận trên 2 giây của tiêu chí 0,6 giây và 1,2 giây. Tính cả các khoảng hồi phục, p50 / p95 / p99 = 1,6 / 2,8 / 71,2 giây, lớn nhất 129,6 giây; phần đuôi này đến từ L7. Lúc dừng máy worker ở L7, micro-batch đang chạy (1.694 bản tin) có task trên executor của máy đó và mất 126 giây mới xong: Spark nhận ra mất executor sau 92 giây rồi chạy lại các task đó trên executor còn lại. Giao dịch đến trong lúc đó chờ trên Kafka. 5 micro-batch kế tiếp đều đầy giới hạn 20.000 bản tin, mỗi micro-batch chạy 5,4–6,9 giây (≈ 2.900–3.700 giao dịch/giây) trên một executor; 29 giây sau khi micro-batch bị treo xong, Speed Layer đã đọc kịp Kafka. Một ngày mô phỏng chỉ dài 226 giây thật, nên ở ngày 2018-09-23 của nguồn A và ngày 2018-09-24 của nguồn B, 31% và 44% số giao dịch của ngày có độ trễ từ 30 giây trở lên. Lỗi rơi vào hai ngày mô phỏng khác nhau vì lúc đó nguồn A đi sau nguồn B, do máy phát A vừa bị thu hồi ở SP3.

**Nhất quán đặc trưng.** 4 ngày của nguồn B không so được là ngày 175, 176, 178, 179. Ngày chỉ đóng khi cả hai nguồn qua mốc, nên khi nguồn A đi sau (SP3, SP4), giao dịch của nguồn B đã hết hạn trong `scored_transactions` (giữ 678 giây thật) trước khi Tác vụ 1 so.

**Chất lượng tích hợp.** 3 ngày có bản tin lặp: ngày 172 (398 bản ghi), 176 (49 bản ghi), 177 (167 bản ghi), sau các lần máy phát chạy lại ở SP3 và SP4; silver đã loại hết.

## 5. Chi tiết triển khai

Hệ thống chạy thật trên AWS: hạ tầng dựng bằng Terraform (`aws/`), các thành phần chạy trên một cụm Kubernetes (`kubernetes/`). Mọi thành phần chỉ đọc địa chỉ và thông tin xác thực từ biến môi trường, nên cùng một mã chạy được trên môi trường thử ở máy cá nhân: Docker Compose (`docker-compose.yml`) gồm Kafka một node, Spark master và worker, MongoDB, và MinIO thay S3.

### 5.1 AWS

Terraform dựng các tài nguyên sau ở vùng `ap-southeast-1` (Singapore):

| Tài nguyên                            | Cấu hình                                                                                                                                                                                                                                   |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 4 máy EC2                             | `m7i.xlarge` (4 vCPU, 16 GiB), Ubuntu 24.04, ổ gốc gp3 100 GiB, cùng subnet mặc định của vùng sẵn sàng `ap-southeast-1a` trong VPC mặc định. Biến `spot_nodes` cho thuê một số máy đầu theo giá spot                                      |
| Cụm k3s                               | k3s v1.34.1 cài lúc máy khởi động: 1 máy control plane (`k3s server`, API ở cổng 6443), 3 máy worker gia nhập cụm qua IP riêng của control plane bằng một token ngẫu nhiên do Terraform sinh. Control plane cũng chạy Pod, nên cụm có 16 vCPU và 64 GiB |
| Security group `k3s-cluster`          | Cho mọi lưu lượng giữa các máy cùng security group và mọi lưu lượng đi ra; mở cổng Kafka ngoài cụm (TCP 32000–32002, 32100) cho security group `replay`; không mở cổng nào từ internet                                                    |
| 2 máy phát (`replay A`, `replay B`)   | Mỗi máy đóng vai một hệ thống thẻ: phát giao dịch và nhãn của một nguồn vào Kafka qua listener ngoài cụm (mục 5.2). `c7i.large` (2 vCPU, 4 GiB), Ubuntu 24.04, ổ gp3 20 GiB, cùng subnet với cụm, security group `replay` (chỉ mở chiều ra). Thuê spot loại persistent: AWS thu hồi thì máy dừng, ổ giữ file tiến độ, có chỗ lại thì máy chạy tiếp. Lần khởi động đầu, máy cài bộ phát lại từ repo git và chạy nó dưới systemd; mỗi lần bộ phát khởi động, máy kéo dữ liệu của nguồn mình từ `replay-input/` trên S3 rồi phát tiếp theo file tiến độ (mục 2.3). Số ngày, tỷ lệ mẫu và $\alpha$ là biến Terraform |
| IAM role, gắn vào máy qua instance profile | Cho phép mọi thao tác trên tài khoản. SSM Agent trên máy dùng nó để đăng ký với AWS Systems Manager; Pod dùng nó để đọc ghi S3 (lấy thông tin xác thực tạm thời từ dịch vụ metadata của máy)                                     |
| Bucket S3 `fraud-lake-<số tài khoản>` | Data Lake (mục 3.1)                                                                                                                                                                                                                        |

Người vận hành vào shell của máy bằng Session Manager của Systems Manager, và chuyển tiếp cổng 6443 của control plane về máy cá nhân cũng qua Session Manager để dùng `kubectl`. Cấu hình của hệ thống không chứa khóa AWS nào.

### 5.2 Kubernetes

**Triển khai bằng GitOps.** Argo CD chạy trong cụm, liên tục so cụm với thư mục `kubernetes/` trên nhánh chính của repo git và áp phần khác biệt; thay đổi làm tay trên cụm bị đưa về như trong git. Application gốc của Argo CD trỏ tới 6 Application con: ba operator (Strimzi cho Kafka, operator MongoDB, Kubeflow Spark Operator), cụm Kafka, replica set MongoDB và ứng dụng. Mỗi operator thêm vào Kubernetes một loại tài nguyên mới (vd `Kafka`, `SparkApplication`) rồi dựng Pod, đĩa, Service theo các tài nguyên loại đó. Mọi thứ trừ Argo CD nằm trong namespace `fraud`.

**Ra phiên bản.** GitHub Actions kiểm tra mọi lần push: ruff, pyright, pytest, kiểm tra manifest, build image. Khi đẩy tag `vX.Y.Z`, CI build image chung từ `docker/spark/Dockerfile`, đẩy lên Docker Hub và ghi tag mới vào `kubernetes/apps/kustomization.yaml`; Argo CD áp commit đó, mọi thành phần của ứng dụng chuyển sang image mới.

**Các thành phần**:

| Thành phần                    | Tài nguyên Kubernetes                                  | Cấu hình                                                                                                                                                                                                                                      |
| ----------------------------- | ------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Kafka                         | `Kafka`, `KafkaNodePool`, 3 `KafkaTopic` (Strimzi)     | Kafka 4.3.2, 3 node, mỗi node vừa là broker vừa là controller (quản lý metadata của cụm theo giao thức KRaft), listener trong cụm `fraud-kafka-kafka-bootstrap:9092`; listener cho máy phát ngoài cụm kiểu NodePort quảng bá IP riêng của máy chứa broker, cổng cố định 32100 (bootstrap) và 32000–32002 (3 broker); topic chỉ tạo qua `KafkaTopic`; mỗi partition có 3 bản sao, `min.insync.replicas = 2`; bộ phát lại ghi với `acks=all` (bản tin được xác nhận khi mọi bản sao đang đồng bộ, ít nhất 2, đã ghi), gửi lại bản tin gửi lỗi tối đa 30 lần cách nhau 1 giây, mỗi kết nối chỉ một yêu cầu chờ xác nhận để giữ thứ tự trong partition; file tiến độ chỉ ghi qua một sự kiện khi sự kiện đó đã được xác nhận, còn lỗi sau các lần gửi lại thì bộ phát lại thoát và systemd chạy lại; mỗi node 50 GiB đĩa |
| MongoDB                       | `MongoDBCommunity`                                     | MongoDB 7.0.14, replica set 3 thành viên, xác thực bằng mật khẩu (SCRAM), user `fraud` đọc ghi database `fraud`; operator sinh Secret chứa chuỗi kết nối                                                                                                     |
| Luồng streaming (mục 3.1, 3.3) | SparkApplication `stream`                             | Chạy liên tục `jobs/stream.py`; driver thoát khi một truy vấn dừng hoặc JVM hết heap, Spark Operator dựng lại driver. Driver 1 core, 2 executor × 2 core                                                                                                                    |
| Bộ điều phối (mục 3)          | Deployment `orchestrator`, 1 Pod                       | Tạo một SparkApplication cho mỗi lần chạy Tác vụ 1 hoặc Tác vụ 2 (driver 1 core, 2 executor × 1 core) và theo dõi tới khi xong; Spark Operator xóa SparkApplication 1 giờ sau khi kết thúc. Khi khởi động, xóa các SparkApplication còn sót từ lần chạy trước |
| Dashboard (mục 3.4)           | Deployment + Service `dashboard`                       | Streamlit, cổng 8501, mở từ máy cá nhân bằng `kubectl port-forward`                                                                                                                                                                         |

**Tài nguyên và bố trí.** Mỗi Pod Kafka, MongoDB được dành 0,5 vCPU và 2 GiB; mỗi Pod Spark 2 GiB bộ nhớ JVM (driver của Speed Layer 4 GiB) cộng 40% cho phần ngoài JVM, trừ executor của Speed Layer. Executor của Speed Layer chạy 2 task cùng lúc nhưng chỉ được dành 1 vCPU, phần còn lại dùng khi máy rảnh; bộ nhớ của nó gồm 1,5 GiB cho JVM và 1,5 GiB cho tiến trình Python, nơi các task đọc MongoDB và tính đặc trưng (mục 3.3). Lúc Tác vụ 1 và Tác vụ 2 chạy cùng lúc, tổng tài nguyên các Pod yêu cầu là ≈ 11,2 vCPU và ≈ 41 GiB, trên 16 vCPU và 64 GiB của cụm. Ba Pod Kafka được ưu tiên đặt trên ba máy khác nhau, ba Pod MongoDB cũng vậy, nên một máy hỏng chỉ mất một bản sao. Webhook của Spark Operator (dịch vụ kiểm tra và điền cấu hình cho mỗi SparkApplication được tạo; lệnh tạo SparkApplication bị từ chối khi webhook không trả lời) chạy 2 bản bắt buộc trên 2 máy khác nhau; khi dọn máy để bảo trì, Kubernetes giữ lại ít nhất 1 bản. Đĩa của Kafka và MongoDB do bộ cấp đĩa `local-path` có sẵn trong k3s tạo trên ổ gốc của máy chạy Pod.

**Cấu hình.** Mọi thành phần của ứng dụng dùng chung một image (Spark 4.2.1, connector Kafka, S3A, code trong `src/`) và nhận cấu hình chung từ một ConfigMap: địa chỉ Kafka, tên database, bucket, vùng AWS, `REPLAY_ALPHA`, và image cho các SparkApplication do bộ điều phối tạo. `MONGO_URI` lấy từ Secret do operator MongoDB sinh. Mật khẩu của user `fraud` là một chuỗi ngẫu nhiên, sinh khi dựng cụm và chỉ nằm trong một Secret của cụm, không nằm trong git.

## 6. Thực nghiệm

### 6.1. Quá trình tối ưu

Trước lượt chạy cuối, hệ thống được chạy bốn lượt trên cùng cụm AWS (mục 5), $\alpha = 382$. Lượt 1–3 bắt đầu bằng việc nạp sẵn bronze của ngày 0–29 rồi phát qua Kafka một đoạn ngày tiếp theo, mỗi lượt có một lần dừng driver của Speed Layer có chủ đích. Lượt 4 là lần chạy đầu của lượt chạy cuối, phát từ ngày 0 trên Data Lake và MongoDB rỗng:

| Lượt | Phiên bản | Ngày phát qua Kafka |
| ---- | --------- | ------------------- |
| 1    | v0.3.1    | 30–59               |
| 2    | v0.3.2    | 60–69               |
| 3    | v0.3.3    | 30–39               |
| 4    | v0.3.3    | 0–21                |

Các chỉ số đo theo mục 4.2. Năm vấn đề đo được và cách xử lý:

| #   | Vấn đề đo được                                                                                                                                                                                                    | Nguyên nhân                                                                                                                                                                                                                                                                                                                                            | Cách xử lý                                                                                                                                                                                                         | Kết quả                                                                                                                                                                                   |
| --- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Lượt 1: độ trễ đầu-cuối p50 7–27 giây, p95 26–56 giây; Processing Rate 799 giao dịch/giây chỉ nhỉnh hơn Input Rate 788 giao dịch/giây; sau khi dừng driver, mất 25 phút mới đọc hết 30.737 bản tin tồn trên Kafka | Bước đọc tổng hợp giờ từ MongoDB (mục 3.3 bước 2) mất 1,3–4,9 giây mỗi micro-batch (trung vị, nguồn A), vì MongoDB đọc từng document trong collection 5,2 triệu document                                                                                                                                                                               | Index phủ (`customer_id`, giờ, `nb_tx`, `sum_amount`) trên `customer_hourly_batch`: MongoDB trả kết quả từ index                                                                                                   | Lượt 2: bước đó còn 0,12 giây (A) và 0,05 giây (B), trung vị; p50/p95/p99 = 2,1 / 4,3 / 5,2 giây; sau khi dừng driver, ≈ 3 phút độ trễ về mức 3–8 giây                                    |
| 2   | Lượt 1: tỷ lệ lệch đặc trưng (mục 4.2d) của nguồn A lên 100% rồi giảm dần trong 5–6 ngày, bắt đầu 2 ngày sau mỗi lần huấn luyện (ngày 34, 41)                                                                     | Khi Tác vụ 2 chạy, executor của Tác vụ 1 phải chờ CPU (tổng CPU các Pod yêu cầu ≈ 10,7 vCPU), Tác vụ 1 mất 465–512 giây, trong khi lúc không có Tác vụ 2 chỉ mất 175–195 giây. Bước tính đặc trưng terminal của ngày $D + 2$ khi đó ở giữa tác vụ nên ghi muộn, Speed Layer điền 0 cho 6 biến terminal                                                 | Tính đặc trưng terminal ở bước đầu tiên của Tác vụ 1 (mục 3.2); executor của Speed Layer chỉ xin 0,5 vCPU (tổng ≈ 10,2 vCPU)                                                                                       | Lượt 2: lệch 0,0 ở mọi ngày, kể cả ngày huấn luyện; Tác vụ 1 chạy cùng Tác vụ 2 mất 197–217 giây; đặc trưng terminal sẵn sàng ≈ 95 giây sau khi ngày đóng, hạn 196 giây                   |
| 3   | Lượt 1: Speed Layer đếm một số giao dịch hai lần, tỷ lệ lệch 0,0003 (A) và 0,0037 (B) ở ngày 2018-05-04                                                                                                           | Bộ phát lại khởi động lại thì gửi lại các sự kiện sau lần lưu tiến độ cuối; silver loại được 33 (A) và 303 (B) bản ghi lặp, nhưng Speed Layer chấm và cộng chúng thêm lần nữa                                                                                                                                                                          | Speed Layer bỏ `tx_id` trùng trong micro-batch và bỏ giao dịch đã có trong `scored_transactions` từ micro-batch trước (mục 3.3 bước 1)                                                                             | Lượt 2: 3 giao dịch được gửi 2 lần; Speed Layer không chấm lại, `customer_hourly_speed` giữ `nb_tx` = 1                                                                                   |
| 4   | Lượt 2: Tác vụ 1 mất 171–217 giây trên 226 giây mỗi ngày mô phỏng (76–96%)                                                                                                                                        | Ghi tổng hợp giờ của một ngày (≈ 170 nghìn document) mất 32–47 giây và xóa tổng hợp giờ của ngày cũ mất 23–48 giây, vì cả hai thao tác cập nhật từng document và từng index trong một collection 5,2 triệu document                                                                                                                                    | Mỗi ngày mô phỏng một collection tổng hợp giờ; dọn dẹp xóa nguyên collection (mục 3.4)                                                                                                                             | Lượt 3: ghi 19–21 giây, xóa 2 giây; Tác vụ 1 mất 124–147 giây (55–65% của 226 giây). Speed Layer đọc tổng hợp giờ từ 31 collection song song mất 0,12 giây (A) và 0,09 giây (B), trung vị |
| 5   | Lượt 4: sau ≈ 80 phút (ngày 21, giờ cao điểm trong ngày), driver của Speed Layer hết heap 4 GiB (`OutOfMemoryError`); hai truy vấn bronze dừng nhưng driver không thoát, nên Spark Operator không dựng lại driver | Bảng tra tổng hợp giờ (≈ 48 dòng cho mỗi giao dịch nguồn A ở ngày 21) dựng từ Arrow thành bảng trên driver: mỗi dòng thành ít nhất 2 đối tượng dòng của Spark trong mỗi kế hoạch truy vấn dùng tới bảng. Giờ cao điểm, micro-batch xử lý chậm dần (bước chấm điểm 0,3 → 5,5 giây), nên micro-batch sau lớn hơn (tới 2.594 giao dịch, 124.760 dòng tra) | Bảng tra dựng trên executor, driver không giữ bảng (mục 3.3); tổng hợp giờ của mỗi khách được gộp theo cửa sổ trước khi đưa vào Spark (mục 3.3 bước 2); driver thoát khi một truy vấn dừng, JVM thoát khi hết heap | Bài thử trong cụm, bảng tra 1 triệu dòng: heap còn sống của driver từ 494–860 MiB xuống 169–204 MiB; bảng tra 20 nghìn dòng: 0,6–0,9 giây và 0,6–1,3 giây mỗi lần tính đặc trưng          |

Trước khi áp cách xử lý của vấn đề 4, hai cách lưu được so trên máy cá nhân với dữ liệu 30 ngày thật (≈ 5,16 triệu document, MongoDB 7.0.14, giới hạn bộ nhớ 2 GiB):

| Thao tác                                               | Một collection | Mỗi ngày một collection        |
| ------------------------------------------------------ | -------------- | ------------------------------ |
| Ghi một ngày                                           | 90–115 giây    | 11–15 giây                     |
| Xóa một ngày                                           | 113–117 giây   | 0,04–0,06 giây                 |
| Đọc tổng hợp giờ cho một micro-batch (≈ 58 nghìn dòng) | 0,149 giây     | 0,176 giây (8 luồng song song) |

### 6.2. Lượt chạy cuối

Lượt chạy cuối phát đủ 183 ngày theo kế hoạch ở `notes/final-run-plan.md`, trên cụm ở mục 5, $\alpha = 382$ (1 ngày mô phỏng ≈ 226 giây thật), bắt đầu từ Data Lake và MongoDB rỗng. Bộ phát lại bắt đầu lúc 16:22 UTC ngày 2026-12-13 và phát xong ngày 182 lúc 04:07 UTC ngày 2026-12-14; Tác vụ 1 của ngày 181 xong lúc 04:07, Tác vụ 2 của ngày 181 lúc 04:22. Số liệu đầy đủ ở `reports/final-run/report.md`, do `tools/run_report.py` tính theo mục 5 của kế hoạch. Giờ dưới đây là giờ UTC.

**Phiên bản của Speed Layer.** Speed Layer được sửa trong lúc chạy. Mỗi lần ra phiên bản, Argo CD triển khai image mới, driver của Speed Layer và bộ điều phối chạy lại (D1–D5 ở bảng lỗi dưới đây). Độ trễ đầu-cuối (mục 4.2b) của từng phiên bản, không tính các khoảng hồi phục sau lỗi:

| Phiên bản | Giờ         | Ngày mô phỏng (≈) | Thay đổi                                                                                                                                                                                  | Giao dịch mỗi micro-batch mỗi nguồn (trung vị) | p50 / p95 / p99 (giây) |
| --------- | ----------- | ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- | ---------------------- |
| v0.3.4    | 16:22–17:13 | 0–13              | Mỗi micro-batch xử lý trong một partition; driver đọc tổng hợp giờ từ MongoDB, ghi `$inc`. Chưa có mô hình (mô hình đầu tiên ở ngày 27), chưa đủ 30 ngày lịch sử                          | 407                                            | 1,2 / 2,0 / 2,3        |
| v0.3.5    | 17:13–23:15 | 13–109            | Gộp tổng hợp giờ theo cửa sổ trước khi đưa vào Spark (mục 6.1, vấn đề 5)                                                                                                                  | 583                                            | 1,8 / 3,4 / 4,4        |
| v0.3.6    | 23:15–00:46 | 109–133           | Chỉ sửa dashboard                                                                                                                                                                         | 686                                            | 1,9 / 3,3 / 4,0        |
| v0.3.7    | 00:46–01:24 | 133–143           | Chia micro-batch theo mã khách thành 4 partition (bằng tổng số core executor); mỗi task tự tra MongoDB và tự ghi; đặc trưng khách hàng vẫn tính bằng hàm Spark dùng chung với Batch Layer; executor của Speed Layer được dành 1 vCPU thay cho 0,5 vCPU | 1.174                                          | 3,9 / 9,1 / 16,6       |
| v0.3.8    | 01:24–02:03 | 143–154           | Chia theo mã khách một lần cho cả micro-batch                                                                                                                                             | 1.070                                          | 3,6 / 5,8 / 13,2       |
| v0.3.9    | 02:03–04:07 | 154–182           | Task tính đặc trưng khách hàng bằng Python trong `mapInArrow` (mục 3.3)                                                                                                                   | 524                                            | 1,6 / 2,6 / 3,2        |

Ở v0.3.7 và v0.3.8, mỗi micro-batch driver dựng lại kế hoạch truy vấn của hàm tính đặc trưng dùng chung với Batch Layer: ≈ 750 lệnh gọi từ Python sang JVM của driver qua py4j (cầu nối giữa tiến trình Python và JVM), ≈ 1 giây mỗi micro-batch. Micro-batch xử lý chậm hơn nên gom nhiều giao dịch hơn (1.174 so với 686 giao dịch ở v0.3.6). Ở v0.3.9 kế hoạch chỉ còn vài phép biến đổi: trung vị mỗi micro-batch mỗi nguồn, driver dựng kế hoạch mất 0,07 giây, chạy job trên executor mất 0,71 giây. Kết quả của v0.3.9 theo các chỉ số ở mục 4.2 nằm ở mục 4.3.

**Thông lượng.** Speed Layer xử lý 32.704.383 giao dịch trong 24.832 micro-batch có dữ liệu. Input Rate trung bình 773 giao dịch/giây, Processing Rate 794 giao dịch/giây (mục 4.2a). Consumer lag trung vị 0 bản tin, lớn nhất 18.098 bản tin (sau một lần driver chạy lại). Năng lực tối đa, tính trên 111 micro-batch đọc phần tồn trên Kafka (từ 5.000 bản tin trở lên), là 1.549 giao dịch/giây, bằng 1,24 lần tải cao điểm 1.246 giao dịch/giây (mục 2.3). Cả lượt, kể cả các khoảng hồi phục và v0.3.7–0.3.8, p50/p95/p99 = 1,9 / 5,2 / 58,2 giây.

**Lỗi và hồi phục.** Thời gian hồi phục tính từ lúc gây lỗi đến khi độ trễ p99 của từng micro-batch trở về dưới phân vị 95 của nó trong 1 giờ trước lỗi (mục 5.2 của kế hoạch). Ngoài L1–L6 của kế hoạch, lượt chạy có thêm L7 (lặp lại L5 trên v0.3.9) và 5 lần AWS thu hồi máy phát spot (SP1–SP5).

| Lỗi     | Giờ                               | Tình huống                                                                                | Diễn biến                                                                                                                                                                                                                                                                                                                                                                                                                  | Độ trễ lớn nhất (giây) | Hồi phục (giây)                                             |
| ------- | --------------------------------- | ----------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- | ----------------------------------------------------------- |
| D1–D5   | 17:12, 23:14, 00:46, 01:24, 02:02 | Triển khai phiên bản mới                                                                  | Driver của Speed Layer chạy lại, micro-batch đầu tiên đọc phần tồn (tới 20.000 bản tin)                                                                                                                                                                                                                                                                                                                                    | 74–126                 | 113–213; D3 1.445 (độ trễ của v0.3.7 cao hơn mức trước lỗi) |
| L1      | 19:15                             | Xóa Pod driver của Speed Layer                                                            | Spark Operator dựng lại driver, các truy vấn đọc tiếp từ checkpoint; micro-batch đầu đọc 9.912 bản tin tồn                                                                                                                                                                                                                                                                                                                 | 35                     | 57                                                          |
| L2      | 20:32                             | Xóa Pod bộ điều phối khi Tác vụ 1 của ngày 65 đang chạy                                   | Pod mới xóa SparkApplication còn sót, chạy lại từ `T_batch`; Speed Layer không bị ảnh hưởng                                                                                                                                                                                                                                                                                                                                | 7                      | –                                                           |
| L3      | 21:46                             | Xóa Pod một broker Kafka                                                                  | Máy phát và Spark tiếp tục ghi, đọc; mất 1–7 giao dịch mỗi nguồn (xem phần không mất giao dịch)                                                                                                                                                                                                                                                                                                                            | 7                      | –                                                           |
| L4      | 23:03                             | Xóa Pod primary của MongoDB                                                               | Replica set bầu primary mới, các thành phần ghi tiếp                                                                                                                                                                                                                                                                                                                                                                       | 5                      | 140                                                         |
| L5      | 00:29                             | Dừng một máy worker 10 phút                                                               | Máy chứa một broker Kafka, một thành viên MongoDB và bản duy nhất của webhook của Spark Operator (lượt này chạy 1 bản). Trong 10 phút, mọi lệnh tạo SparkApplication bị trả lỗi 500, bộ điều phối khởi động lại 6 lần tới khi máy chạy lại; Tác vụ 1 của các ngày 128–131 bị dồn lại; driver Tác vụ 2 của ngày 125 nằm trên máy đó nên nguồn B không có phiên bản `day125` | 26                     | 52                                                          |
| L6      | 01:53                             | Dừng máy phát A 2 phút                                                                    | Máy phát A phát tiếp từ file tiến độ; ngày chỉ đóng khi mốc của cả hai nguồn qua                                                                                                                                                                                                                                                                                                                                           | –                      | 0                                                           |
| SP1–SP4 | 21:52, 22:08, 03:17, 03:31        | AWS thu hồi máy phát spot (SP1–SP3: máy A; SP4: cả hai máy)                               | Máy chạy lại sau 39–171 giây, bộ phát lại phát tiếp từ file tiến độ                                                                                                                                                                                                                                                                                                                                                        | 16                     | 8, –, 116, 309                                              |
| L7      | 03:25                             | Dừng máy worker của L5 10 phút, trên v0.3.9                                               | Máy chứa một executor của Speed Layer. Spark nhận ra mất executor sau 92 giây; tới khi máy chạy lại, Speed Layer chạy với một executor (2 core)                                                                                                                                                                                                                                                                            | 130                    | 158                                                         |
| SP5, R1 | 03:46, 03:52                      | AWS thu hồi cả hai máy phát; vùng sẵn sàng `ap-southeast-1a` hết chỗ cho `c7i.large` spot | Hủy yêu cầu spot, chạy bộ phát lại của cả hai nguồn trên máy control plane, phát tiếp từ giao dịch đã chấm muộn nhất của mỗi nguồn                                                                                                                                                                                                                                                                                         | 6                      | 10                                                          |

Ở L2, L3, SP2 không có đỉnh độ trễ: độ trễ lớn nhất trong 1 giờ sau lỗi (≤ 7 giây) ngang mức trước lỗi. Ở L6, độ trễ p99 không vượt mức trước lỗi. Lúc L7, mỗi micro-batch 500–1.000 giao dịch, một executor (2 partition mỗi nguồn) cho p50 1,2–1,5 giây, hai executor (4 partition) cho 1,5–1,7 giây. Bộ phát lại của lượt này chạy lại thì phát tiếp từ thời gian mô phỏng đã lưu, không phát dồn phần thời gian đã dừng: mỗi phút dừng làm nguồn đó đi sau ≈ 6,4 giờ mô phỏng.

**Batch Layer.** Tác vụ 1 của 182 ngày (0–181) đều xong. Ở 83 ngày có log bộ điều phối, thời gian cả tác vụ (gồm khởi động Pod) lớn nhất 193 giây (ngày 168), hạn 226 giây; đặc trưng terminal sẵn sàng muộn nhất 105 giây sau khi ngày đóng (ngày 170), hạn 196 giây. Thời gian trong driver (`batch_seconds`, nguồn B) tăng từ 60 giây ở ngày 0 lên 132–164 giây từ ngày 150, theo lượng lịch sử đọc cho đặc trưng terminal và đặc trưng khách hàng. Ở mọi (ngày, nguồn), số bản ghi bronze bằng silver cộng quarantine cộng bản tin lặp; 6 ngày có bản tin lặp (49–398 bản ghi) sau các lần máy phát chạy lại, silver đã loại hết.

**Nhất quán đặc trưng** (mục 4.2d). Tỷ lệ lệch bằng 0 ở mọi (ngày, nguồn) đã so, trừ nguồn A ngày 130–133: 100%, 98%, 65%, 10% số giao dịch của ngày. Đó là các ngày Speed Layer chấm điểm trong lúc L5 chặn Tác vụ 1: đặc trưng terminal của các ngày này được ghi muộn, Speed Layer điền 0 cho 6 biến terminal (nguồn B không có đặc trưng terminal, lệch 0 ở cùng các ngày). Ở L7, webhook không nằm trên máy bị dừng, ngày 170–175 lệch 0. `scored_transactions` giữ giao dịch 678 giây thật (3 ngày mô phỏng). Khi ngày đóng muộn vì một nguồn đi sau nguồn kia (máy phát dừng) hoặc Tác vụ 1 bị dồn lại, một phần giao dịch đã hết hạn trước khi Tác vụ 1 so: ở 24 (nguồn, ngày) từ ngày 128, số giao dịch được so ít hơn số giao dịch silver, 4 ngày của nguồn B không còn giao dịch nào để so.

**Không mất giao dịch.** 351 trên 364 (nguồn, ngày) khớp từng giao dịch với dữ liệu đã phát. 12 (nguồn, ngày) thiếu 1–16 giao dịch, tổng 61 giao dịch, đều là các ngày mô phỏng đang phát lúc một broker dừng hoặc gia nhập lại (L3, L5, L7). Bộ phát lại của lượt này dùng thư viện kafka-python, ghi với `acks=1`, không gửi lại (`retries = 0`) và không kiểm kết quả từng lệnh gửi: bản tin gửi lỗi khi broker dừng hoặc khi partition đổi leader bị bỏ qua, còn file tiến độ vẫn ghi qua thời điểm đó. Bộ phát lại hiện tại ghi như mục 5.2; trên cụm Kafka 3 node chạy trên máy cá nhân, cùng 136.738 sự kiện (6 ngày, 2 nguồn) và cùng lịch lỗi (dừng broker làm leader của nhiều partition nhất, 15 giây sau bật lại; 18 giây sau giết tiến trình của broker làm leader của nhiều partition nhất lúc đó, 15 giây sau bật lại), bộ phát lại của lượt này mất 65 sự kiện, bộ phát lại hiện tại mất 0; thêm giết bộ phát lại 10 giây và dừng 2 trên 3 broker cùng lúc 12 giây, vẫn mất 0. (B, ngày 2018-09-28) thiếu 11 giao dịch: ở R1, mốc phát tiếp lấy theo giao dịch đã chấm muộn nhất, vì file tiến độ nằm trên ổ của máy phát đã dừng. Số bản ghi nhãn ở bronze khớp số giao dịch gian lận 7 ngày trước ở 172 trên 176 ngày; 4 ngày còn lại thừa 1–5 bản ghi do máy phát gửi lại sau khi chạy lại, Tác vụ 2 gộp nhãn theo `tx_id` nên không đếm trùng.

**Mô hình.** 45 phiên bản: 23 của nguồn A, 22 của nguồn B (thiếu `day125` do L5). Nguồn A: PR-AUC 0,32 ở `day027`, 0,58–0,63 từ `day055`; CP@100 0,96–0,99 từ `day062`. Nguồn B: PR-AUC 0,986–0,988, CP@100 = 1 ở mọi phiên bản. Thời gian huấn luyện tăng theo tập huấn luyện tới khi tập đủ 60 ngày (từ `day083`, ≈ 5,8 triệu dòng ở A, ≈ 4,9 triệu dòng ở B): 98 → 335–444 giây (A), 107 → 438–586 giây (B).

**Tài nguyên.** CPU trung bình của 4 máy cụm 25–43%, lớn nhất 86% (CloudWatch, chu kỳ 5 phút); 2 máy phát 6–8%. Theo `kubectl top` mỗi 60 giây (trung vị / lớn nhất): driver Speed Layer 0,74 / 1,55 vCPU và 2.361 / 3.862 MiB; executor Speed Layer 0,43 / 2,91 vCPU và 2.473 / 2.850 MiB; mỗi Pod Kafka 0,08 / 1,24 vCPU và 1.212 / 1.310 MiB; mỗi Pod MongoDB 0,37 / 2,03 vCPU và 950 / 1.255 MiB.

**Dữ liệu tích lũy.** So lúc `T_batch` = 60 và lúc `T_batch` = 181:

| Dữ liệu                                                      | `T_batch` = 60                                                    | `T_batch` = 181                                                |
| ------------------------------------------------------------ | ----------------------------------------------------------------- | -------------------------------------------------------------- |
| S3 bronze (`tx_a`, `tx_b`, `fraud_labels`)                   | 368 MiB                                                           | 1.095 MiB                                                      |
| S3 silver                                                    | 294 MiB                                                           | 880 MiB                                                        |
| S3 gold (đặc trưng, mô hình)                                 | 579 MiB                                                           | 1.777 MiB                                                      |
| MongoDB `customer_hourly_batch_*`, `customer_hourly_speed_*` | 30 + 2 collection, mỗi collection ≈ 172 nghìn document, 19–27 MiB | như cũ                                                         |
| MongoDB `terminal_features`                                  | 200.000 document                                                  | như cũ                                                         |
| Kafka, tổng 9 bản sao partition mỗi topic                    | –                                                                 | `tx_a` 7.958 MiB, `tx_b` 29.604 MiB, `fraud_feedbacks` 455 MiB |

Dữ liệu ở S3 và Kafka tăng theo số ngày đã phát; các collection có dọn dẹp ở mục 3.4 giữ kích thước không đổi.

**Mở rộng ngang Batch Layer.** Sau khi Speed Layer hết dữ liệu, Tác vụ 1 và Tác vụ 2 của ngày 181 được chạy lại với 1, 2, 4 executor (mỗi executor 1 core, mục 5.2 của kế hoạch):

| Job      | Executor | Cả job, gồm khởi động Pod (giây) | Trong driver (giây) | Bước dài nhất (giây) |
| -------- | -------- | -------------------------------- | ------------------- | -------------------- |
| Tác vụ 1 | 1        | 200–205                          | 180–187             | terminal 104–111     |
| Tác vụ 1 | 2        | 135                              | 119                 | terminal 62–63       |
| Tác vụ 1 | 4        | 110                              | 89–90               | terminal 38–39       |
| Tác vụ 2 | 1        | 1.718                            | A 722, B 977        | –                    |
| Tác vụ 2 | 2        | 852                              | A 366, B 465        | –                    |
| Tác vụ 2 | 4        | 486                              | A 211, B 259        | –                    |

Từ 1 lên 4 executor, thời gian trong driver của Tác vụ 1 giảm 2,0 lần (bước terminal 2,8 lần; bước chuẩn hóa giữ ≈ 16–18 giây), của Tác vụ 2 giảm 3,4 lần (A) và 3,8 lần (B).

## 7. Hướng phát triển

- **Tổng theo khúc cập nhật dần trong Speed Layer.** Hiện mỗi micro-batch đọc lại toàn bộ tổng hợp giờ 30 ngày của các khách có mặt rồi gộp theo khúc (mục 3.3 bước 2). Hướng phát triển là Serving Layer giữ sẵn cho mỗi khách số giao dịch và tổng tiền của từng khúc, rồi cập nhật kiểu cửa sổ trượt: thời gian mô phỏng trôi tới đâu thì cộng tổng hợp mới vào khúc gần nhất và chuyển phần vừa vượt mốc sang khúc kế tiếp hoặc trừ khỏi cửa sổ 30 ngày. Tổng hợp giờ của Batch giữ thêm 2 ngày (32 ngày đã đóng thay vì 30, cùng ngày hiện tại ở Speed là 33 ngày), mỗi cửa sổ $n$ ngày giữ 3 tổng theo mốc ngày ($n$, $n + 1$, $n + 2$ ngày, vd 30, 31, 32 ngày), nên mỗi khách có 9 tổng; micro-batch chỉ đọc vài con số của mỗi khách thay vì ≈ 70 tổng hợp giờ (trung vị số document đọc cho mỗi khách nguồn A ở v0.3.9). Trạng thái này cập nhật theo cùng các quy tắc đã dùng cho tổng hợp giờ: khi Batch ghi tổng hợp của ngày $D$ và đặt `T_batch = D` (mục 3.4), khi giao dịch đến trễ được cộng vào giờ đã qua, và khi micro-batch chạy lại (`last_batch_id`).
- **Co giãn ngang Speed Layer theo tải.** Speed Layer hiện chạy cố định 2 executor, mỗi micro-batch chia thành số partition bằng tổng số core (mục 3.3). Ở tải của lượt chạy cuối (500–1.000 giao dịch mỗi micro-batch mỗi nguồn), một executor với 2 partition cho p50 1,2–1,5 giây, hai executor với 4 partition cho 1,5–1,7 giây (mục 6.2, L7): mỗi task tốn một phần thời gian cố định để đọc tổng hợp giờ từ 31 collection, nên chia nhỏ micro-batch hơn không làm nó nhanh hơn. Hướng phát triển là để số executor theo tải (dynamic allocation của Spark) và đặt số partition theo số giao dịch của micro-batch.

## Tham khảo

[1] [European Central Bank — Report on card fraud in 2020 and 2021 (05/2023)](https://www.ecb.europa.eu/pub/cardfraud/html/ecb.cardfraudreport202305~5d832d6515.en.html)

[2] [Transaction data simulator — Reproducible Machine Learning for Credit Card Fraud detection - Practical handbook](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/SimulatedDataset.html#association-of-customer-profiles-to-terminals)

[3] [Baseline feature transformation — Reproducible Machine Learning for Credit Card Fraud detection - Practical handbook](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/BaselineFeatureTransformation.html)

[4] [Baseline fraud detection system — Reproducible Machine Learning for Credit Card Fraud detection - Practical handbook](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/BaselineModeling.html)

[5] [Threshold-free metrics — Reproducible Machine Learning for Credit Card Fraud detection - Practical handbook](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_4_PerformanceMetrics/ThresholdFree.html)

[6] [Precision top-k metrics — Reproducible Machine Learning for Credit Card Fraud detection - Practical handbook](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_4_PerformanceMetrics/TopKBased.html)

[7] [Sidratul, M.; Dewanjee, S. — CreditTransAct: A Profile-Driven Dataset for Scalable Credit Card Fraud Detection, Mendeley Data, V1 (2026)](https://data.mendeley.com/datasets/y64bbnm2s3/1)

[8] [Javelin Strategy & Research — Convergence and Control: The Future of Credit Issuing Platforms (02/2026)](https://www.fisglobal.com/-/media/fisglobal/files/PDF/white-paper/Tech-Convergence-and-Control-The-Future-of-Credit-Issuing-Platforms-FIS.pdf)

[9] [Databricks — What is the medallion lakehouse architecture?](https://docs.databricks.com/aws/en/lakehouse/medallion)

[10] [Pinterest Engineering — Partition Finalization in Pinterest's Next-Generation DB Ingestion Framework (09/2026)](https://medium.com/pinterest-engineering/partition-finalization-in-pinterests-next-generation-db-ingestion-framework-4c7da6e4cc8f)

[11] [Visa — Fiscal 2025 Annual Report](https://s29.q4cdn.com/385744025/files/doc_downloads/2025/Visa-Fiscal-2025-Annual-Report.pdf)

[12] [Mastercard — 2025 Annual Letter to Shareholders (04/2026)](https://www.mastercard.com/global/en/news-and-trends/stories/2026/Michael-Miebach-ceo-2025-annual-letter-to-shareholders.html)

[13] [Business Standard — UPI ends 2025 strong with record 21.63 bn transactions (01/2026)](https://www.business-standard.com/industry/news/upi-ends-2025-strong-note-record-transactions-december-126010100687_1.html)

[14] [Lao Động — NAPAS tăng tốc chuyển đổi số, mở rộng thanh toán QR và dịch vụ Tap and Pay trong năm 2025](https://news.laodong.vn/thong-tin-doanh-nghiep/napas-tang-toc-chuyen-doi-so-mo-rong-thanh-toan-qr-va-dich-vu-tap-and-pay-trong-nam-2025-1614591.ldo)

[15] [Visa Inc. — Form 10-K, fiscal 2018](https://www.sec.gov/Archives/edgar/data/0001403161/000140316118000055/v093018.htm)

[16] [Visa Inc. — Form 10-K, fiscal 2010](https://www.sec.gov/Archives/edgar/data/0001403161/000119312510265236/d10k.htm)

[17] [Mastercard — Mastercard supercharges consumer protection with gen AI (02/2024)](https://newsroom.mastercard.com/news/press/2024/february/mastercard-supercharges-consumer-protection-with-gen-ai)

[18] [Stripe — How we built it: Stripe Radar](https://stripe.com/blog/how-we-built-it-stripe-radar)

[19] [Stripe — Issuing real-time authorizations](https://docs.stripe.com/docs/issuing/controls/real-time-authorizations)

[20] [Checkout.com — Relay authorization requests](https://www.checkout.com/docs/card-issuing/manage-issuing-transactions/relay-authorization-requests)
