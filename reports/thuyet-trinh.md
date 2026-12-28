# Nội dung thuyết trình: Xây dựng hệ thống cảnh báo gian lận thẻ

Thời lượng 10 phút, 9 trang nội dung (không tính trang bìa và trang cảm ơn).

| Yêu cầu của giảng viên | Trang | Thời gian |
|---|---|---|
| Mô tả và phân tích bài toán | 1, 2, 3 | 2 phút 30 giây |
| Kiến trúc hệ thống | 4 | 1 phút 15 giây |
| Các xử lý | 5, 6 | 2 phút 05 giây |
| Minh họa (demo) và đánh giá | 7, 8, 9 | 4 phút |
| **Tổng** | **9** | **9 phút 50 giây** |

Mỗi trang có hai phần: **Trên slide** là chữ và hình đưa lên màn hình, **Lời nói** là phần người trình bày nói.

---

## Trang bìa

- Xây dựng hệ thống cảnh báo gian lận thẻ
- Học phần IT4931, mã lớp, giảng viên hướng dẫn
- Họ tên và MSSV của hai thành viên

---

## 1. Gian lận thẻ: hiếm nhưng đắt (45 giây)

**Trên slide**

- Châu Âu (khu vực SEPA), năm 2021: mất **1,53 tỷ EUR** vì gian lận thẻ [1]
- Khoảng **4.800 giao dịch mới có 1** giao dịch gian lận [1]
- Một ngân hàng Đan Mạch từng có **1.200 cảnh báo giả mỗi ngày** [2]

> Tìm ra gian lận đủ sớm, mà không làm điều tra viên ngập trong cảnh báo giả.

Chữ nhỏ cuối trang: [1] European Central Bank, Report on card fraud in 2020 and 2021. [2] Teradata, Danske Bank: Innovating in Artificial Intelligence.

**Lời nói**

Năm 2021, riêng khu vực thanh toán chung châu Âu mất hơn một tỷ rưỡi euro vì gian lận thẻ. Nhưng gian lận lại rất hiếm: khoảng 4.800 giao dịch mới có một. Hiếm như vậy nên rất dễ nghi nhầm. Một ngân hàng Đan Mạch từng có 1.200 cảnh báo giả mỗi ngày, cái nào cũng phải có người kiểm tra. Vì vậy bài toán có hai vế: tìm ra gian lận đủ sớm, và không làm phí công điều tra viên.

---

## 2. Ba câu hỏi hệ thống phải trả lời (50 giây)

**Trên slide**

Người dùng: **điều tra viên**, mỗi ngày kiểm tra được **100 thẻ** cho mỗi hệ thống thẻ (giả định).

| Câu hỏi | Đo bằng |
|---|---|
| Cảnh báo có kịp không? | Thời gian từ lúc nhận giao dịch đến lúc có điểm rủi ro |
| Điều tra viên có mất công vô ích không? | Trong 100 thẻ đứng đầu, bao nhiêu thẻ đúng là bị gian lận |
| Số liệu có tin được không? | Số giao dịch bị thiếu, bị đếm trùng, bị chấm trên số liệu sai |

Khó thêm: kết luận gian lận **đến muộn 7 ngày** (giả định).

**Lời nói**

Người dùng hệ thống là điều tra viên. Họ phải gọi cho chủ thẻ để xác minh, nên nhóm giả định mỗi ngày họ chỉ xem được 100 thẻ. Từ công việc đó, nhóm đặt ba câu hỏi. Một, cảnh báo có kịp không. Hai, trong 100 thẻ đưa lên, bao nhiêu thẻ đúng là bị gian lận. Ba, số liệu có tin được không. Có một điểm khó: hôm nay thẻ bị gian lận, nhưng phải khoảng 7 ngày sau mới có kết luận. Lúc chấm điểm, hệ thống chỉ được dùng những kết luận đã có.

---

## 3. Dữ liệu: hai hệ thống thẻ, 32,7 triệu giao dịch (55 giây)

**Trên slide**

| | Hệ thống A | Hệ thống B |
|---|---|---|
| Số giao dịch trong 183 ngày | 17,7 triệu | 15 triệu |
| Tỷ lệ gian lận (% số giao dịch) | 0,84% | 4,90% |
| Bản tin | 5 trường | 18 trường |
| Biết gì | **Thiết bị** nào được quẹt | **Hoàn cảnh**: kênh, mạng, xác thực |

- Dữ liệu tổng hợp, phát lại nhanh gấp **382 lần** thời gian thật
- Tải lên hệ thống: trung bình **790**, cao điểm **1.246 giao dịch/giây**

**Lời nói**

Kịch bản là một ngân hàng có hai hệ thống thẻ, bản tin khác hẳn nhau. Hệ thống A chỉ gửi 5 trường, nhưng biết thẻ được quẹt ở thiết bị nào. Hệ thống B gửi 18 trường, không có mã thiết bị, nhưng biết giao dịch đi qua kênh nào, mạng nào, xác thực ra sao. Dữ liệu thật của ngân hàng không được công khai nên nhóm dùng dữ liệu tổng hợp. Nhóm phát lại 183 ngày trong khoảng nửa ngày, nên lúc cao điểm có hơn 1.200 giao dịch mỗi giây.

---

## 4. Kiến trúc Lambda: một nhánh nhanh, một nhánh chậm (1 phút 15 giây)

**Trên slide**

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

**Lời nói**

Hệ thống phải làm hai việc ngược nhau: chấm giao dịch mới trong vài giây, và tính lại chính xác lịch sử của mọi khách, mọi thiết bị. Kiến trúc Lambda tách hai việc đó thành hai nhánh. Mọi giao dịch và nhãn đi vào Kafka. Nhãn là kết luận gian lận của điều tra viên. Từ Kafka, dữ liệu đi hai đường. Đường thứ nhất vào nhánh nhanh, chấm điểm ngay. Đường thứ hai vào kho S3, giữ toàn bộ lịch sử. Mỗi khi hết một ngày dữ liệu, nhánh chậm đọc kho này để tính lại hồ sơ. Cứ 7 ngày, nó huấn luyện lại mô hình. Hai nhánh gặp nhau ở MongoDB, và dashboard đọc từ đó. Tất cả chạy trên cụm 4 máy ở AWS. Kafka và MongoDB có 3 bản, nên một máy hỏng thì vẫn chạy.

---

## 5. Nhánh nhanh: chấm điểm một giao dịch (1 phút 05 giây)

**Trên slide**

Nhận giao dịch → chuẩn hóa → **tra hồ sơ** → mô hình chấm điểm → ghi điểm

Ví dụ: một giao dịch gian lận ở hệ thống A, số tiền **52,47**

| Hồ sơ | Con số | Nhận xét |
|---|---|---|
| Khách, 30 ngày qua | Trung bình 55,56 mỗi giao dịch | Bình thường |
| Thiết bị, 7 ngày có nhãn gần nhất | **5 trong 8** giao dịch là gian lận | **Đáng ngờ** |

Mô hình: rừng ngẫu nhiên (Random Forest), mỗi hệ thống thẻ một mô hình.

**Lời nói**

Mỗi giây, nhánh nhanh gom các giao dịch mới thành một lô. Nó đưa hai loại bản tin về cùng một khung, tra hồ sơ, rồi cho mô hình chấm điểm. Hồ sơ là các con số tóm tắt lịch sử. Lấy một ví dụ thật trong dữ liệu. Đây là một giao dịch gian lận, số tiền 52,47. Nhìn riêng nó thì không có gì lạ, vì khách này trung bình vẫn chi khoảng 55. Nhưng tra hồ sơ thiết bị thì thấy: trong 7 ngày gần nhất đã có nhãn, thiết bị này có 8 giao dịch thì 5 cái là gian lận. Nhiều khả năng thiết bị này đã bị xâm nhập. Vì vậy hồ sơ phải có sẵn và phải đúng trước khi giao dịch đến.

---

## 6. Nhánh chậm: tính lại hồ sơ và ghép hai nhánh (1 phút)

**Trên slide**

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

**Lời nói**

Khi một ngày dữ liệu kết thúc, nhánh chậm làm sạch dữ liệu của ngày đó, rồi tính lại hồ sơ. Câu hỏi là ghép hai nhánh thế nào để không đếm trùng. Cách làm là đặt một ranh giới theo ngày. Giả sử nhánh chậm vừa xong ngày 10. Khi chấm giao dịch mới, số liệu đến hết ngày 10 lấy từ nhánh chậm, từ ngày 11 trở đi lấy từ nhánh nhanh. Mỗi ngày chỉ một nhánh phụ trách. Cuối cùng, nhánh chậm tính lại những hồ sơ mà nhánh nhanh đã dùng để chấm điểm. Hai bên khớp nhau thì điểm số mới đáng tin.

---

## 7. Demo (2 phút)

**Trên slide**

1. Giao dịch đang được phát vào hệ thống
2. Danh sách 100 thẻ đáng ngờ nhất trong ngày
3. Số giao dịch đã chấm và độ trễ

**Thao tác và lời nói**

| Thời gian | Làm gì | Nói gì |
|---|---|---|
| 0:00–0:25 | Mở cửa sổ của bộ phát dữ liệu | "Đây là chương trình đóng vai hai hệ thống thẻ. Nó đang gửi giao dịch vào Kafka, đúng thứ tự thời gian." |
| 0:25–1:10 | Mở dashboard, phần "Top 100 thẻ nghi vấn theo ngày" | "Đây là màn hình của điều tra viên. Bên trái là hệ thống A, bên phải là B. Cột score là điểm rủi ro cao nhất trong ngày của thẻ, n_tx là số giao dịch của thẻ. Điều tra viên gọi lần lượt từ trên xuống." |
| 1:10–1:40 | Kéo xuống phần "Vận hành", đọc số giao dịch đã chấm, bấm R để tải lại trang | "Hệ thống đã chấm chừng này giao dịch. Em tải lại trang, con số tăng lên, tức giao dịch vẫn đang được chấm." |
| 1:40–2:00 | Chỉ vào ba ô p50, p95, p99 | "Đây là độ trễ. p95 nghĩa là 95% số giao dịch có điểm trong khoảng thời gian này." |

**Dự phòng khi demo trục trặc:** chiếu ảnh chụp của lượt chạy cuối trong `reports/final-run/`: `dashboard-L7-01.png` (danh sách thẻ) và `dashboard-L7-05.png` (vận hành), và nói rõ đây là ảnh chụp.

Ảnh vận hành ghi p95 là 5,2 giây, còn trang 8 ghi 2,6 giây. Khi chiếu ảnh, nói luôn: "Dashboard gộp cả lượt chạy, tính cả các phiên bản cũ và những lúc có sự cố. Trang sau là số của riêng phiên bản cuối, lúc chạy bình thường."

---

## 8. Đánh giá: trả lời ba câu hỏi (1 phút 15 giây)

**Trên slide**

Chạy trên AWS, đủ 183 ngày dữ liệu, có cố ý gây sự cố. Số liệu của phiên bản cuối (ngày 154–182):

| Câu hỏi | Kết quả | Mục tiêu | |
|---|---|---|---|
| Có kịp không? | 95% giao dịch có điểm trong 2,6 giây | 1–2 giây | Chưa đạt |
| Có mất công vô ích không? | Trong 100 thẻ đứng đầu: A đúng 97–99 thẻ, B đúng 100 thẻ | Càng gần 100 càng tốt | Tốt |
| Có thiếu giao dịch không? | Thiếu 45 giao dịch | 0 | Chưa đạt |
| Có chấm trên hồ sơ sai không? | 0%, kiểm tra được 89% số giao dịch | Gần 0% | Đạt |

Độ trễ không tính các khoảng hồi phục. Số thẻ đúng đo trên tập kiểm tra của 4 lần huấn luyện cuối. Khi tắt hẳn một máy: giao dịch chờ lâu nhất 130 giây, sau 158 giây trở lại bình thường.

**Lời nói**

Nhóm chạy đủ 183 ngày dữ liệu trên AWS, trong lúc chạy cố ý tắt máy để thử sức chịu đựng. Câu một, có kịp không: 95% giao dịch có điểm trong 2,6 giây. Mục tiêu là 2 giây, nên chưa đạt, nhưng vẫn là vài giây. Khi tắt hẳn một máy, giao dịch chậm nhất phải chờ hơn hai phút, rồi hệ thống tự trở lại bình thường. Câu hai, điều tra viên có mất công không: trong 100 thẻ đưa lên, hệ thống A đúng 97 đến 99 thẻ, B đúng cả 100. Câu ba, số liệu có tin được không: không giao dịch nào trong số đã kiểm tra bị chấm trên hồ sơ sai. Nhưng có 45 giao dịch bị thiếu, mất trước khi vào hệ thống. Nguyên nhân ở trang sau.

---

## 9. Bài học và hạn chế (45 giây)

**Trên slide**

**Bài học**

- **Gửi xong chưa phải là đã nhận.** Bộ phát cũ không kiểm tra Kafka đã nhận chưa. Bản mới chờ xác nhận và gửi lại. Thử cùng một kịch bản lỗi trên máy cá nhân: bản cũ mất 65 bản tin, bản mới mất 0.
- **Đọc lịch sử mới là phần chậm**, không phải chấm điểm. Tối ưu cách đọc: 95% giao dịch có điểm trong 26–56 giây → 4,3 giây.

**Hạn chế**

- Dữ liệu tổng hợp: B dễ hơn thực tế, vài thuộc tính gần như quyết định luôn kết quả
- 100 thẻ mỗi ngày chỉ phủ khoảng 13% số thẻ gian lận của A, 2,5% của B

**Lời nói**

Phần lớn giao dịch bị thiếu là do bộ phát gửi đi mà không kiểm tra Kafka đã nhận chưa. Nhóm đã sửa: chờ xác nhận, lỗi thì gửi lại. Thử lại trên máy cá nhân thì không mất bản tin nào, nhưng chưa chạy lại đủ 183 ngày trên AWS. Bài học thứ hai: phần chậm nhất là đọc lịch sử, không phải chấm điểm. Về hạn chế, dữ liệu là tổng hợp nên kết quả của B đẹp hơn thực tế. Và 100 thẻ mỗi ngày mới phủ được một phần nhỏ số thẻ bị gian lận, nên giới hạn chính là sức người.

---

## Trang cảm ơn

- Cảm ơn thầy cô và các bạn đã lắng nghe

---

## Chuẩn bị trước buổi trình bày

- [ ] In đen trắng báo cáo hoặc slide cho giảng viên. Sơ đồ ở trang 4 phân biệt hai nhánh bằng chữ in hoa, không dựa vào màu.
- [ ] Máy tính, sạc, dây nối máy chiếu, mạng dự phòng.
- [ ] Demo: bật hệ thống từ trước, vì danh sách thẻ chỉ có sau khi mô hình đầu tiên được huấn luyện (28 ngày dữ liệu, khoảng 1 giờ 45 phút ở tốc độ phát 382 lần).
- [ ] Chép sẵn ảnh dự phòng của trang 7 vào máy trình bày.
- [ ] Đọc thử có bấm giờ ít nhất một lần.
