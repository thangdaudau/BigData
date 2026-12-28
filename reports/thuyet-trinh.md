# Nội dung thuyết trình: Xây dựng hệ thống cảnh báo gian lận thẻ

Thời lượng 10 phút, 9 trang nội dung (không tính trang bìa và trang cảm ơn).

| Yêu cầu của giảng viên | Trang | Thời gian |
|---|---|---|
| Mô tả và phân tích bài toán | 1, 2, 3 | 2 phút 30 giây |
| Kiến trúc hệ thống | 4 | 1 phút 15 giây |
| Các xử lý | 5, 6 | 2 phút 05 giây |
| Minh họa (demo) và đánh giá | 7, 8, 9 | 4 phút |
| **Tổng** | **9** | **9 phút 50 giây** |

---

## Trang bìa

- Xây dựng hệ thống cảnh báo gian lận thẻ
- Học phần IT4931, mã lớp, giảng viên hướng dẫn
- Họ tên và MSSV của hai thành viên

---

## 1. Gian lận thẻ: hiếm nhưng đắt (45 giây)

- Châu Âu (khu vực SEPA), năm 2021: mất **1,53 tỷ EUR** vì gian lận thẻ [1]
- Khoảng **4.800 giao dịch mới có 1** giao dịch gian lận [1]
- Một ngân hàng Đan Mạch từng có **1.200 cảnh báo giả mỗi ngày**, cái nào cũng phải có người kiểm tra [2]

> Tìm ra gian lận đủ sớm, mà không làm điều tra viên ngập trong cảnh báo giả.

Chữ nhỏ cuối trang: [1] European Central Bank, Report on card fraud in 2020 and 2021. [2] Teradata, Danske Bank: Innovating in Artificial Intelligence.

---

## 2. Ba câu hỏi hệ thống phải trả lời (50 giây)

Người dùng: **điều tra viên**, mỗi ngày kiểm tra được **100 thẻ** cho mỗi hệ thống thẻ (giả định).

| Câu hỏi | Đo bằng |
|---|---|
| Cảnh báo có kịp không? | Thời gian từ lúc nhận giao dịch đến lúc có điểm rủi ro |
| Điều tra viên có mất công vô ích không? | Trong 100 thẻ đứng đầu, bao nhiêu thẻ đúng là bị gian lận |
| Số liệu có tin được không? | Số giao dịch bị thiếu, bị đếm trùng, bị chấm trên số liệu sai |

Khó thêm: kết luận gian lận (gọi là **nhãn**) đến muộn **7 ngày** (giả định).

---

## 3. Dữ liệu: hai hệ thống thẻ, 32,7 triệu giao dịch (55 giây)

| | Hệ thống A | Hệ thống B |
|---|---|---|
| Số giao dịch trong 183 ngày | 17,7 triệu | 15 triệu |
| Tỷ lệ gian lận (% số giao dịch) | 0,84% | 4,90% |
| Bản tin | 5 trường | 18 trường |
| Biết gì | **Thiết bị** nào được quẹt | **Hoàn cảnh**: kênh, mạng, xác thực |

- Dữ liệu tổng hợp, phát lại nhanh gấp **382 lần** thời gian thật
- Tải lên hệ thống: trung bình **790**, cao điểm **1.246 giao dịch/giây**

---

## 4. Kiến trúc Lambda: một nhánh nhanh, một nhánh chậm (1 phút 15 giây)

```mermaid
flowchart LR
    N["Hai hệ thống thẻ<br/>và luồng nhãn"] --> K["Kafka<br/>nhận dữ liệu"]
    K --> S["NHÁNH NHANH<br/>Spark Streaming<br/>chấm điểm mỗi giây"]
    K --> L["Kho dữ liệu S3<br/>toàn bộ lịch sử"]
    L <--> B["NHÁNH CHẬM<br/>Spark<br/>tổng hợp mỗi ngày,<br/>huấn luyện mỗi 7 ngày"]
    S <--> M["MongoDB<br/>hồ sơ, điểm rủi ro"]
    B --> M
    B -. mô hình mới .-> S
    M --> D["Dashboard<br/>cho điều tra viên"]
```

Chạy trên AWS: cụm Kubernetes 4 máy; Kafka và MongoDB đều có 3 bản trên 3 máy khác nhau.

---

## 5. Nhánh nhanh: chấm điểm một giao dịch (1 phút 05 giây)

Nhận giao dịch → chuẩn hóa → **tra hồ sơ** → mô hình chấm điểm → ghi điểm

**Hồ sơ**: các con số tóm tắt lịch sử của một khách hoặc một thiết bị.

Ví dụ: một giao dịch gian lận ở hệ thống A, số tiền **52,47**

| Hồ sơ | Con số | Nhận xét |
|---|---|---|
| Khách, 30 ngày qua | Trung bình 55,56 mỗi giao dịch | Bình thường |
| Thiết bị, 7 ngày có nhãn gần nhất | **5 trong 8** giao dịch là gian lận | **Đáng ngờ** |

Mô hình: rừng ngẫu nhiên (Random Forest), mỗi hệ thống thẻ một mô hình.

---

## 6. Nhánh chậm: tính lại hồ sơ và ghép hai nhánh (1 phút)

Khi một ngày dữ liệu kết thúc:

1. Làm sạch: tách bản tin lỗi, bỏ bản tin lặp
2. Tính lại hồ sơ của khách và thiết bị
3. Kiểm tra: tính lại hồ sơ mà nhánh nhanh đã dùng, so xem có khớp không

Ghép hai nhánh, ví dụ nhánh chậm vừa xong ngày 10:

| Giao dịch của | Lấy từ |
|---|---|
| Ngày 10 trở về trước | Nhánh chậm |
| Ngày 11 đến hiện tại | Nhánh nhanh |

→ Mỗi ngày chỉ do **một** nhánh phụ trách, không giao dịch nào bị đếm hai lần.

---

## 7. Demo (2 phút)

| Bước | Thao tác | Cho thấy |
|---|---|---|
| 1 | Mở cửa sổ của bộ phát dữ liệu | Giao dịch của hai hệ thống thẻ đang được gửi vào Kafka |
| 2 | Mở dashboard, phần "Top 100 thẻ nghi vấn theo ngày" | Danh sách của điều tra viên: `score` là điểm rủi ro cao nhất trong ngày của thẻ, `n_tx` là số giao dịch |
| 3 | Kéo xuống phần "Vận hành", bấm R để tải lại trang | Số giao dịch đã chấm tăng lên |
| 4 | Chỉ vào ba ô p50, p95, p99 | Độ trễ; p95 là mức mà 95% số giao dịch không vượt quá |

**Dự phòng khi demo trục trặc:** ảnh chụp của lượt chạy cuối trong `reports/final-run/`: `dashboard-L7-01.png` (danh sách thẻ) và `dashboard-L7-05.png` (vận hành).

Ảnh vận hành ghi p95 là 5,2 giây, khác số 2,6 giây ở trang 8: ảnh gộp cả lượt chạy, tính cả các phiên bản cũ và những lúc có sự cố; trang 8 là số của riêng phiên bản cuối, lúc chạy bình thường.

---

## 8. Đánh giá: trả lời ba câu hỏi (1 phút 15 giây)

Chạy trên AWS, đủ 183 ngày dữ liệu, có cố ý gây sự cố. Số liệu của phiên bản cuối (ngày 154–182):

| Câu hỏi | Kết quả | Mục tiêu | |
|---|---|---|---|
| Có kịp không? | 95% giao dịch có điểm trong 2,6 giây | 1–2 giây | Chưa đạt |
| Có mất công vô ích không? | Trong 100 thẻ đứng đầu: A đúng 97–99 thẻ, B đúng 100 thẻ | Càng gần 100 càng tốt | Tốt |
| Có thiếu giao dịch không? | Thiếu 45 giao dịch, mất trước khi vào hệ thống | 0 | Chưa đạt |
| Có chấm trên hồ sơ sai không? | 0%, kiểm tra được 89% số giao dịch | Gần 0% | Đạt |

Độ trễ không tính các khoảng hồi phục. Số thẻ đúng đo trên tập kiểm tra của 4 lần huấn luyện cuối. Khi tắt hẳn một máy: giao dịch chờ lâu nhất 130 giây, sau 158 giây trở lại bình thường.

---

## 9. Bài học và hạn chế (45 giây)

**Bài học**

- **Gửi xong chưa phải là đã nhận.** Phần lớn giao dịch thiếu là do bộ phát cũ không kiểm tra Kafka đã nhận chưa. Bản mới chờ xác nhận và gửi lại. Thử cùng một kịch bản lỗi trên máy cá nhân: bản cũ mất 65 bản tin, bản mới mất 0. Chưa chạy lại đủ 183 ngày trên AWS.
- **Đọc lịch sử mới là phần chậm**, không phải chấm điểm. Tối ưu cách đọc: 95% giao dịch có điểm trong 26–56 giây → 4,3 giây.

**Hạn chế**

- Dữ liệu tổng hợp: B dễ hơn thực tế, vài thuộc tính gần như quyết định luôn kết quả
- 100 thẻ mỗi ngày chỉ phủ khoảng 13% số thẻ gian lận của A, 2,5% của B: giới hạn chính là sức người

---

## Trang cảm ơn

- Cảm ơn thầy cô và các bạn đã lắng nghe

---

## Chuẩn bị trước buổi trình bày

- [ ] In đen trắng báo cáo hoặc slide cho giảng viên. Sơ đồ ở trang 4 phân biệt hai nhánh bằng chữ in hoa, không dựa vào màu.
- [ ] Máy tính, sạc, dây nối máy chiếu, mạng dự phòng.
- [ ] Demo: bật hệ thống từ trước, vì danh sách thẻ chỉ có sau khi mô hình đầu tiên được huấn luyện (28 ngày dữ liệu, khoảng 1 giờ 45 phút ở tốc độ phát 382 lần).
- [ ] Chép sẵn ảnh dự phòng của trang 7 vào máy trình bày.
- [ ] Trình bày thử có bấm giờ ít nhất một lần.
