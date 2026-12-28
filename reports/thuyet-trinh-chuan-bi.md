# Chuẩn bị thuyết trình (không đưa lên slide)

Nội dung slide nằm ở `thuyet-trinh.md`.

## Thời lượng

| Yêu cầu của giảng viên | Trang | Thời gian |
|---|---|---|
| Mô tả và phân tích bài toán | 1 (45 giây), 2 (50 giây), 3 (55 giây) | 2 phút 30 giây |
| Kiến trúc hệ thống | 4 | 1 phút 15 giây |
| Các xử lý | 5 (65 giây), 6 (60 giây) | 2 phút 05 giây |
| Minh họa (demo) và đánh giá | 7 (120 giây), 8 (75 giây), 9 (45 giây) | 4 phút |
| **Tổng** | **9** | **9 phút 50 giây** |

## Thao tác demo (trang 7)

| Bước | Thao tác | Cho thấy |
|---|---|---|
| 1 | Mở cửa sổ của bộ phát dữ liệu | Giao dịch của hai hệ thống thẻ đang được gửi vào Kafka |
| 2 | Mở dashboard, phần "Top 100 thẻ nghi vấn theo ngày" | `score` là điểm rủi ro cao nhất trong ngày của thẻ, `n_tx` là số giao dịch |
| 3 | Kéo xuống phần "Vận hành", bấm R để tải lại trang | Số giao dịch đã chấm tăng lên |
| 4 | Chỉ vào ba ô p50, p95, p99 | Độ trễ; p95 là mức mà 95% số giao dịch không vượt quá |

**Ảnh dự phòng** của lượt chạy cuối, trong `reports/final-run/`: `dashboard-L7-01.png` (danh sách thẻ), `dashboard-L7-05.png` (vận hành).

Ảnh vận hành ghi p95 là 5,2 giây, khác số 2,6 giây ở trang 8: ảnh gộp cả lượt chạy, tính cả các phiên bản cũ và những lúc có sự cố; trang 8 là số của riêng phiên bản cuối, lúc chạy bình thường.

## Việc cần làm

- [ ] Điền mã lớp, giảng viên, họ tên và MSSV vào trang bìa của slide.
- [ ] In đen trắng báo cáo hoặc slide cho giảng viên.
- [ ] Máy tính, sạc, dây nối máy chiếu, mạng dự phòng, ảnh dự phòng chép sẵn.
- [ ] Bật hệ thống từ trước: danh sách thẻ chỉ có sau khi mô hình đầu tiên được huấn luyện (28 ngày dữ liệu, khoảng 1 giờ 45 phút ở tốc độ phát 382 lần).
- [ ] Trình bày thử có bấm giờ ít nhất một lần.
