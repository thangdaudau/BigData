# Xây dựng hệ thống cảnh báo gian lận thẻ

Học phần: IT4931

Mã lớp: [mã lớp]

Giảng viên hướng dẫn: [tên giảng viên]

Sinh viên thực hiện: [họ tên – MSSV], [họ tên – MSSV]

---

# 1. Gian lận thẻ: hiếm nhưng đắt

- Khu vực thanh toán chung châu Âu, năm 2021: mất **1,53 tỷ EUR** vì gian lận thẻ [1]
- Khoảng **4.800 giao dịch** mới có **1** giao dịch gian lận [1]
- Một ngân hàng Đan Mạch từng có **1.200 cảnh báo giả mỗi ngày**, tất cả đều phải có người kiểm tra [2]

**Bài toán: tìm ra gian lận đủ sớm, mà không làm điều tra viên ngập trong cảnh báo giả.**

[1] European Central Bank, Report on card fraud in 2020 and 2021

[2] Teradata, Danske Bank: Innovating in Artificial Intelligence and Deep Learning to Detect Sophisticated Fraud

---

# 2. Ba câu hỏi hệ thống phải trả lời

Người dùng là **điều tra viên**, mỗi ngày kiểm tra được **100 thẻ** cho mỗi hệ thống thẻ (giả định)

| Câu hỏi | Đo bằng |
|---|---|
| Cảnh báo có kịp không? | Thời gian từ lúc nhận giao dịch đến lúc có điểm rủi ro; tốc độ xử lý so với tốc độ đến |
| Điều tra viên có mất công vô ích không? | Số thẻ đúng là bị gian lận trong 100 thẻ đứng đầu |
| Số liệu có tin được không? | Số giao dịch bị thiếu, bị đếm trùng |

**Điểm khó:** kết luận gian lận (gọi là *nhãn*) đến muộn **7 ngày** (giả định)

---

# 3. Dữ liệu: hai hệ thống thẻ, 32,7 triệu giao dịch

| | Hệ thống A | Hệ thống B |
|---|---|---|
| Số giao dịch trong 183 ngày | 17,7 triệu | 15 triệu |
| Tỷ lệ gian lận (% số giao dịch) | 0,84% | 4,90% |
| Bản tin | 5 trường | 18 trường |
| Thông tin chính | **Thiết bị** thanh toán | **Hoàn cảnh**: kênh, mạng, xác thực |

- Dữ liệu tổng hợp, phát lại nhanh gấp **382 lần** thời gian thật
- Tải lên hệ thống: trung bình **790**, cao điểm **1.246** giao dịch/giây

---

# 4. Hệ thống A: gian lận dồn vào ít thiết bị

![Gian lận dồn vào ít thiết bị](analysis/a_terminals.png)

Trong hình, *terminal* là thiết bị thanh toán

Bản tin chỉ có: mã giao dịch, thời điểm, khách, thiết bị, số tiền

- **Thiết bị bị xâm nhập:** 5% số thiết bị nhiều gian lận nhất chứa **65,88%** số giao dịch gian lận
- **Số tiền lớn:** mọi giao dịch trên 220 đơn vị tiền đều là gian lận, chiếm **62,86%** số tiền gian lận
- **Khách hay bị gian lận:** 5% số khách nhiều gian lận nhất chứa **30,22%** số giao dịch gian lận

**76,92% số giao dịch gian lận có số tiền từ 220 trở xuống, nhìn bản tin thì giống giao dịch thường. Muốn nhận ra phải xem lịch sử: thiết bị đó gần đây có gian lận không, khách đó thường chi bao nhiêu**

---

# 5. Hệ thống B: gian lận lộ ra ở hoàn cảnh giao dịch

Tỷ lệ gian lận chung của B là 4,90%

| Dấu hiệu                                      | Tỷ lệ gian lận | Chiếm % số gian lận của B |
| --------------------------------------------- | -------------- | ------------------------- |
| Truy cập qua mạng ẩn danh Tor                 | **58,76%**     | 27,39%                    |
| Phiên giao dịch dưới 30 giây                  | **46,34%**     | 67,12%                    |
| Đổi thông tin đăng nhập trong 24 giờ trước đó | **39,60%**     | 34,61%                    |
| Sai mã bảo mật của thẻ (CVV)                  | **38,17%**     | 47,61%                    |
| Giao dịch từ 0 đến 6 giờ sáng                 | **23,48%**     | 53,66%                    |

Giao dịch không cần thẻ vật lý: 30,15% số giao dịch, nhưng khoảng **92%** số gian lận

**Bản tin B có mạng, phiên, CVV nhưng không có mã thiết bị; bản tin A thì ngược lại. Thông tin đầu vào khác nhau nên mỗi hệ thống thẻ có một mô hình riêng**

---

# 6. Kiến trúc Lambda: nhánh nhanh và nhánh chậm

![Kiến trúc hệ thống](thuyet-trinh-kien-truc.png)

- **Nhánh nhanh:** chấm điểm giao dịch mới trong vài giây
- **Nhánh chậm:** tính lại chính xác từ toàn bộ lịch sử
- Đã chạy trên AWS: cụm Kubernetes 4 máy, Kafka và MongoDB đều có 3 bản trên 3 máy khác nhau

---

# 7. Hệ thống chấm điểm một giao dịch thế nào?

**Nhận giao dịch → Chuẩn hóa → Tra hồ sơ → Mô hình chấm điểm → Ghi điểm**

*Hồ sơ* là các con số tóm tắt lịch sử của một khách hoặc một thiết bị

Ví dụ: một giao dịch gian lận ở hệ thống A ngày 23/9, số tiền **52,47**

| Hồ sơ | Con số | Nhận xét |
|---|---|---|
| Khách, 30 ngày qua | Trung bình 55,56 mỗi giao dịch | Bình thường |
| Thiết bị, 7 ngày đã có đủ nhãn (8/9 – 14/9) | **5 trong 8** giao dịch là gian lận | **Đáng ngờ** |

- **Hồ sơ thiết bị:** nhánh chậm tính sẵn mỗi ngày
- **Hồ sơ khách:** ghép hai nhánh. Ví dụ chấm một giao dịch ngày 11, khi nhánh chậm đã tính xong ngày 10:
  - Từ ngày 10 trở về trước: lấy của nhánh chậm
  - Ngày 11: lấy của nhánh nhanh
- **Mô hình:** rừng ngẫu nhiên (Random Forest), mỗi hệ thống thẻ một mô hình, học lại mỗi 7 ngày

---

# 8. Đánh giá: trả lời ba câu hỏi

Lượt chạy 183 ngày dữ liệu trên AWS, có cố ý gây sự cố; số liệu của phiên bản cuối

| Câu hỏi                       | Mục tiêu                             | Kết quả                              | Đánh giá |
| ----------------------------- | ------------------------------------ | ------------------------------------ | -------- |
| Có kịp không?                 | 95% giao dịch có điểm trong 1–2 giây | 2,6 giây (không tính lúc hồi phục)   | Chưa đạt |
| Xử lý kịp tốc độ đến không?   | Không thấp hơn tốc độ đến            | Đến 708, xử lý 767 giao dịch/giây    | Đạt      |
| Có mất công vô ích không?     | Càng gần 100 thẻ đúng càng tốt       | A: 97–99 thẻ, B: 100 thẻ             | Tốt      |
| Có thiếu giao dịch không?     | 0                                    | Thiếu 45, mất trước khi vào hệ thống | Chưa đạt |
| Có đếm trùng giao dịch không? | 0                                    | 0, đã loại hết 614 bản tin gửi lặp   | Đạt      |

**Khi tắt một máy:** giao dịch chờ lâu nhất 130 giây, sau 158 giây trở lại bình thường

---

# 9. Kết quả qua thời gian

![Số thẻ đúng trong 100 thẻ đứng đầu](thuyet-trinh-the-dung.png)

- Hệ thống A cần khoảng **hai tháng dữ liệu** mới ổn định: có lần huấn luyện, hơn nửa số thẻ trong danh sách là cảnh báo giả
- Hệ thống B ổn định ngay từ lần huấn luyện đầu

![95% giao dịch có điểm trong bao nhiêu giây](thuyet-trinh-do-tre.png)

- Ngày thường: 95% giao dịch có điểm trong 2–3 giây
- Hai cột cao là cùng **một lần tắt máy**: khi phát lại nhanh, một ngày dữ liệu chỉ dài 226 giây thật

---

# 10. Bài học và hạn chế

**Bài học**

- **Gửi xong chưa phải là đã nhận:** bộ phát cũ không kiểm tra Kafka đã nhận chưa. Bản mới chờ xác nhận và gửi lại. Thử cùng kịch bản lỗi trên máy cá nhân: từ mất 65 bản tin còn 0
- **Đọc lịch sử mới là phần chậm nhất**, không phải chấm điểm. Sau khi tối ưu cách đọc, 95% giao dịch có điểm trong 4,3 giây, trước đó là 26–56 giây

**Hạn chế**

- Dữ liệu tổng hợp, hệ thống B dễ đoán hơn thực tế. Ví dụ số lần nhập sai trước khi giao dịch thành công: sai đúng 4, 6 hoặc 10 lần thì **99,99%** trở lên là gian lận, sai 5 lần thì chỉ **0,50%**
- 100 thẻ mỗi ngày chỉ phủ khoảng 13% số thẻ gian lận của A và 2,5% của B
- Bộ phát mới chưa được chạy lại trên AWS với đủ 183 ngày

---

# 11. Demo

1. Hai hệ thống thẻ gửi giao dịch vào Kafka
2. Danh sách 100 thẻ đáng ngờ nhất trong ngày
3. Số giao dịch đã chấm và độ trễ

---

# Cảm ơn thầy cô và các bạn đã lắng nghe
