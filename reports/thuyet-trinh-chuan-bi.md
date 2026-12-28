# Chuẩn bị thuyết trình (không đưa lên slide)

Nội dung slide nằm ở `thuyet-trinh.md`.

## Thời lượng

| Yêu cầu của giảng viên | Trang | Thời gian |
|---|---|---|
| Mô tả và phân tích bài toán | 1 (35 giây), 2 (45 giây), 3 (40 giây), 4 (35 giây), 5 (35 giây) | 3 phút 10 giây |
| Kiến trúc hệ thống | 6 | 1 phút 05 giây |
| Các xử lý | 7 (60 giây), 8 (55 giây) | 1 phút 55 giây |
| Minh họa (demo) và đánh giá | 9 (110 giây), 10 (70 giây), 11 (45 giây) | 3 phút 45 giây |
| **Tổng** | **11** | **9 phút 55 giây** |

## Thao tác demo (trang 9)

| Bước | Thao tác | Cho thấy |
|---|---|---|
| 1 | Mở cửa sổ của bộ phát dữ liệu | Giao dịch của hai hệ thống thẻ đang được gửi vào Kafka |
| 2 | Mở dashboard, phần "Top 100 thẻ nghi vấn theo ngày" | `score` là điểm rủi ro cao nhất trong ngày của thẻ, `n_tx` là số giao dịch |
| 3 | Kéo xuống phần "Vận hành", bấm R để tải lại trang | Số giao dịch đã chấm tăng lên |
| 4 | Chỉ vào ba ô p50, p95, p99 | Độ trễ; p95 là mức mà 95% số giao dịch không vượt quá |

**Ảnh dự phòng** của lượt chạy cuối, trong `reports/final-run/`: `dashboard-L7-01.png` (danh sách thẻ), `dashboard-L7-05.png` (vận hành).

Ảnh vận hành ghi p95 là 5,2 giây, khác số 2,6 giây ở trang 10: ảnh gộp cả lượt chạy, tính cả các phiên bản cũ và những lúc có sự cố; trang 10 là số của riêng phiên bản cuối, lúc chạy bình thường.

## Việc cần làm

- [ ] Điền mã lớp, giảng viên, họ tên và MSSV vào trang bìa của slide.
- [ ] In đen trắng báo cáo hoặc slide cho giảng viên.
- [ ] Máy tính, sạc, dây nối máy chiếu, mạng dự phòng, ảnh dự phòng chép sẵn.
- [ ] Bật hệ thống từ trước: danh sách thẻ chỉ có sau khi mô hình đầu tiên được huấn luyện (28 ngày dữ liệu, khoảng 1 giờ 45 phút ở tốc độ phát 382 lần).
- [ ] Trình bày thử có bấm giờ ít nhất một lần.
