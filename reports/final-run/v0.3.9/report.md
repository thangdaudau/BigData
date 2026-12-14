# Lượt chạy cuối, phần chạy v0.3.9 (tạo lúc 2026-12-14 10:05 UTC)

Speed Layer từ 02:04 UTC ngày 2026-12-14 tới hết lượt; Batch Layer ngày 154–181; mô hình từ `day160`. Cả lượt: `../report.md`.

## Thông lượng Speed Layer

| Micro-batch có dữ liệu | Giao dịch | Thời gian (giây thật) | Input Rate (gd/giây) | Processing Rate (gd/giây) | Lag lớn nhất (bản tin) | Lag trung vị (bản tin) |
|---|---|---|---|---|---|---|
| 4833 | 5186912 | 7331 | 708 | 767 | 11310 | 0 |

Năng lực tối đa: 3224 giao dịch/giây, tính trên 8 micro-batch đọc phần tồn trên Kafka (≥ 5000 bản tin).

## Độ trễ đầu-cuối (giây)

| Phạm vi | Giao dịch | p50 | p95 | p99 | Lớn nhất |
|---|---|---|---|---|---|
| cả lượt | 5185759 | 1.6 | 2.8 | 71.2 | 129.6 |
| cả lượt trừ khoảng hồi phục | 4356349 | 1.6 | 2.6 | 3.2 | 9.2 |
| nguồn A | 2848360 | 1.4 | 2.5 | 93.6 | 126.8 |
| nguồn B | 2337399 | 1.8 | 3.1 | 53.7 | 129.6 |

Theo giờ trong ngày mô phỏng:

| Giờ | Giao dịch | p50 | p95 | p99 | Lớn nhất |
|---|---|---|---|---|---|
| 0 | 71414 | 1.7 | 2.7 | 3.4 | 8.8 |
| 1 | 75332 | 1.5 | 2.9 | 12.7 | 15.7 |
| 2 | 106721 | 1.6 | 119.6 | 125.3 | 126.7 |
| 3 | 110666 | 1.5 | 97.6 | 106.2 | 108.8 |
| 4 | 138643 | 1.5 | 71.3 | 90.2 | 94.1 |
| 5 | 143336 | 1.4 | 2.3 | 4.2 | 8.7 |
| 6 | 220043 | 1.4 | 2.3 | 2.9 | 5.4 |
| 7 | 244190 | 1.5 | 2.3 | 3.2 | 4.7 |
| 8 | 265286 | 1.5 | 2.4 | 2.9 | 5.3 |
| 9 | 283429 | 1.6 | 2.4 | 2.9 | 5.2 |
| 10 | 298751 | 1.6 | 2.5 | 2.9 | 3.8 |
| 11 | 305913 | 1.6 | 2.6 | 3.2 | 13.9 |
| 12 | 321538 | 1.6 | 2.6 | 3.2 | 126.8 |
| 13 | 336463 | 1.6 | 3 | 8.7 | 13.5 |
| 14 | 335873 | 1.6 | 64.1 | 108.8 | 129.6 |
| 15 | 313721 | 1.6 | 3.3 | 55.6 | 64.2 |
| 16 | 299929 | 1.7 | 18.5 | 37.4 | 44 |
| 17 | 267445 | 1.7 | 2.8 | 5 | 9 |
| 18 | 223167 | 1.7 | 2.8 | 3.7 | 6.1 |
| 19 | 198103 | 1.7 | 2.8 | 3.3 | 4.2 |
| 20 | 181809 | 1.7 | 2.7 | 3.3 | 4.4 |
| 21 | 159632 | 1.7 | 2.7 | 3.4 | 4 |
| 22 | 148970 | 1.7 | 2.7 | 3.2 | 4.5 |
| 23 | 135385 | 1.7 | 2.7 | 4.6 | 8.4 |

Theo ngày mô phỏng:

| Ngày | Giao dịch | p50 | p95 | p99 | Lớn nhất |
|---|---|---|---|---|---|
| 2018-09-01 | 46856 | 1.7 | 2.9 | 3.7 | 4.4 |
| 2018-09-02 | 137805 | 1.6 | 2.7 | 3.5 | 5.1 |
| 2018-09-03 | 178394 | 1.6 | 2.6 | 3.1 | 3.8 |
| 2018-09-04 | 178389 | 1.7 | 2.7 | 3.5 | 4.5 |
| 2018-09-05 | 178205 | 1.7 | 2.6 | 3.2 | 3.9 |
| 2018-09-06 | 178593 | 1.7 | 2.8 | 3.5 | 4.7 |
| 2018-09-07 | 178239 | 1.6 | 2.7 | 3.2 | 4.6 |
| 2018-09-08 | 179345 | 1.5 | 2.4 | 2.9 | 5.2 |
| 2018-09-09 | 178242 | 1.5 | 2.4 | 2.8 | 3.4 |
| 2018-09-10 | 179573 | 1.6 | 2.4 | 2.9 | 3.6 |
| 2018-09-11 | 178220 | 1.7 | 2.7 | 3.2 | 4.4 |
| 2018-09-12 | 178470 | 1.7 | 2.7 | 3.2 | 4.1 |
| 2018-09-13 | 178241 | 1.7 | 2.8 | 3.5 | 4.7 |
| 2018-09-14 | 178508 | 1.6 | 2.8 | 3.6 | 4.7 |
| 2018-09-15 | 178429 | 1.5 | 2.5 | 3.1 | 5.3 |
| 2018-09-16 | 178957 | 1.5 | 2.4 | 2.8 | 4.4 |
| 2018-09-17 | 178682 | 1.6 | 2.5 | 2.9 | 3.6 |
| 2018-09-18 | 178352 | 1.6 | 2.7 | 3.3 | 4.2 |
| 2018-09-19 | 178592 | 1.7 | 2.6 | 2.9 | 3.7 |
| 2018-09-20 | 178301 | 1.7 | 2.8 | 3.2 | 4.2 |
| 2018-09-21 | 179201 | 1.5 | 2.6 | 3 | 3.8 |
| 2018-09-22 | 136799 | 1.4 | 2.3 | 3.3 | 126.8 |
| 2018-09-23 | 220444 | 1.7 | 114.7 | 123.8 | 126.7 |
| 2018-09-24 | 178026 | 2.4 | 80.5 | 118.8 | 129.6 |
| 2018-09-25 | 178166 | 1.6 | 3.1 | 5.4 | 8.4 |
| 2018-09-26 | 179082 | 1.6 | 2.8 | 8 | 15.7 |
| 2018-09-27 | 178944 | 1.6 | 2.6 | 3.3 | 6.2 |
| 2018-09-28 | 178508 | 1.5 | 2.5 | 4.6 | 6.1 |
| 2018-09-29 | 179097 | 1.4 | 2.2 | 2.5 | 3.4 |
| 2018-09-30 | 178278 | 1.4 | 2.1 | 2.5 | 3 |
| 2018-10-01 | 821 | 2.4 | 3 | 3.1 | 3.2 |

## Hồi phục sau lỗi

| Lỗi | Giờ UTC | Ghi chú | Hồi phục (giây) | Micro-batch lớn nhất (bản tin) | p99 trong khoảng (giây) | Độ trễ lớn nhất (giây) | Tác vụ 1 trong khoảng (ngày: giây) |
|---|---|---|---|---|---|---|---|
| SP3 | 03:17:19 | AWS thu hồi máy spot replay A (i-0fe8018449d9e5576); chạy lại 03:18:41Z | 116 | 2388 | 4 | 4.5 | 171: 185 |
| L7 | 03:25:42 | dừng máy worker ip-172-31-42-129 (i-0f53361e068d63366) 10 phút (lặp lại L5 trên v0.3.9) | 158 | 19997 | 126.3 | 129.6 | 172: 171, 173: 157 |
| SP4 | 03:31:19 | AWS thu hồi máy spot replay A (i-0fe8018449d9e5576) và replay B (i-07e9f7c6e80aa59f3); chạy lại 03:34:10Z | 309 | 11192 | 13.2 | 15.7 | 174: 167, 175: 191 |
| SP5 | 03:46:25 | AWS thu hồi máy spot replay A (i-0fe8018449d9e5576) và replay B (i-07e9f7c6e80aa59f3); ap-southeast-1a hết chỗ (capacity-not-available) | chưa hồi phục | 4368 | 2.7 | 6.1 | 177: 183, 178: 173, 179: 173, 180: 169, 181: 169 |
| R1 | 03:52:49 | bộ phát lại A và B chạy tiếp trên control plane (hủy yêu cầu spot của hai máy phát) | 10 | 4368 | 5.9 | 6.1 | - |

## Tác vụ 1, chất lượng tích hợp, nhất quán đặc trưng

Hạn: cả tác vụ 226 giây, đặc trưng terminal 196 giây kể từ khi ngày đóng. `tổng` tính từ log bộ điều phối (gồm khởi động pod), `driver` là `batch_seconds` của nguồn B.

| Ngày | Ngày lịch | Tổng (giây) | Driver (giây) | Terminal sẵn sàng (giây) | Lệch A | Lệch B | Lặp | Đến trễ | Từng bước (giây, nguồn B) |
|---|---|---|---|---|---|---|---|---|---|
| 154 | 2018-09-02 | 169 | 146 | 86 | 0 | 0 | 0 | 0 | terminal=65 normalize=18 hourly=18 features=30 mismatch=6 stats=7 late=3 cleanup=2 |
| 155 | 2018-09-03 | 185 | 156 | 97 | 0 | 0 | 0 | 0 | terminal=70 normalize=19 hourly=18 features=33 mismatch=6 stats=8 late=2 cleanup=2 |
| 156 | 2018-09-04 | 187 | 159 | 99 | 0 | 0 | 0 | 0 | terminal=73 normalize=19 hourly=20 features=32 mismatch=7 stats=8 late=3 cleanup=2 |
| 157 | 2018-09-05 | 191 | 160 | 103 | 0 | 0 | 0 | 0 | terminal=74 normalize=19 hourly=20 features=32 mismatch=6 stats=7 late=2 cleanup=2 |
| 158 | 2018-09-06 | 163 | 139 | 88 | 0 | 0 | 0 | 0 | terminal=65 normalize=17 hourly=14 features=29 mismatch=6 stats=6 late=3 cleanup=1 |
| 159 | 2018-09-07 | 163 | 140 | 86 | 0 | 0 | 0 | 0 | terminal=65 normalize=17 hourly=15 features=30 mismatch=6 stats=6 late=2 cleanup=2 |
| 160 | 2018-09-08 | 163 | 140 | 87 | 0 | 0 | 0 | 0 | terminal=66 normalize=19 hourly=15 features=28 mismatch=5 stats=6 late=2 cleanup=1 |
| 161 | 2018-09-09 | 185 | 157 | 99 | 0 | 0 | 0 | 0 | terminal=74 normalize=19 hourly=18 features=32 mismatch=5 stats=8 late=2 cleanup=2 |
| 162 | 2018-09-10 | 187 | 158 | 99 | 0 | 0 | 0 | 0 | terminal=73 normalize=21 hourly=18 features=32 mismatch=6 stats=7 late=2 cleanup=2 |
| 163 | 2018-09-11 | 187 | 157 | 99 | 0 | 0 | 0 | 0 | terminal=70 normalize=19 hourly=20 features=33 mismatch=6 stats=8 late=2 cleanup=2 |
| 164 | 2018-09-12 | 187 | 158 | 99 | 0 | 0 | 0 | 0 | terminal=72 normalize=20 hourly=20 features=32 mismatch=5 stats=8 late=3 cleanup=2 |
| 165 | 2018-09-13 | 163 | 140 | 88 | 0 | 0 | 0 | 0 | terminal=67 normalize=16 hourly=15 features=28 mismatch=7 stats=6 late=2 cleanup=2 |
| 166 | 2018-09-14 | 167 | 144 | 89 | 0 | 0 | 0 | 0 | terminal=68 normalize=19 hourly=15 features=29 mismatch=5 stats=6 late=3 cleanup=1 |
| 167 | 2018-09-15 | 169 | 145 | 95 | 0 | 0 | 0 | 0 | terminal=72 normalize=17 hourly=15 features=29 mismatch=5 stats=6 late=2 cleanup=1 |
| 168 | 2018-09-16 | 193 | 164 | 101 | 0 | 0 | 0 | 0 | terminal=75 normalize=23 hourly=18 features=33 mismatch=6 stats=8 late=3 cleanup=2 |
| 169 | 2018-09-17 | 187 | 158 | 102 | 0 | 0 | 0 | 0 | terminal=75 normalize=19 hourly=17 features=32 mismatch=6 stats=7 late=3 cleanup=1 |
| 170 | 2018-09-18 | 189 | 160 | 105 | 0 | 0 | 0 | 0 | terminal=78 normalize=19 hourly=18 features=32 mismatch=6 stats=7 late=2 cleanup=2 |
| 171 | 2018-09-19 | 185 | 157 | 102 | 0 | 0 | 0 | 0 | terminal=76 normalize=20 hourly=16 features=31 mismatch=5 stats=8 late=2 cleanup=2 |
| 172 | 2018-09-20 | 171 | 148 | 92 | 0 | 0 | 398 | 0 | terminal=71 normalize=18 hourly=15 features=30 mismatch=5 stats=7 late=3 cleanup=1 |
| 173 | 2018-09-21 | 157 | 132 | 90 | 0 | 0 | 0 | 0 | terminal=67 normalize=16 hourly=11 features=28 mismatch=4 stats=5 late=2 cleanup=1 |
| 174 | 2018-09-22 | 167 | 144 | 90 | 0 | 0 | 0 | 0 | terminal=70 normalize=18 hourly=14 features=29 mismatch=6 stats=6 late=2 cleanup=1 |
| 175 | 2018-09-23 | 191 | 164 | 104 | 0 | None | 0 | 0 | terminal=79 normalize=21 hourly=17 features=33 mismatch=5 stats=8 late=2 cleanup=1 |
| 176 | 2018-09-24 | 177 | 152 | 94 | 0 | None | 49 | 0 | terminal=72 normalize=19 hourly=18 features=30 mismatch=5 stats=7 late=3 cleanup=2 |
| 177 | 2018-09-25 | 183 | 156 | 99 | 0 | 0 | 167 | 0 | terminal=75 normalize=18 hourly=19 features=30 mismatch=5 stats=7 late=3 cleanup=2 |
| 178 | 2018-09-26 | 173 | 149 | 96 | 0 | None | 0 | 0 | terminal=74 normalize=18 hourly=15 features=31 mismatch=3 stats=6 late=2 cleanup=1 |
| 179 | 2018-09-27 | 173 | 150 | 95 | 0 | None | 0 | 0 | terminal=74 normalize=19 hourly=15 features=31 mismatch=4 stats=6 late=2 cleanup=2 |
| 180 | 2018-09-28 | 169 | 145 | 96 | 0 | 0 | 0 | 0 | terminal=74 normalize=17 hourly=14 features=28 mismatch=4 stats=7 late=2 cleanup=1 |
| 181 | 2018-09-29 | 169 | 146 | 94 | 0 | 0 | 0 | 0 | terminal=73 normalize=17 hourly=14 features=30 mismatch=5 stats=6 late=3 cleanup=1 |

Số (ngày, nguồn) vi phạm bronze = silver + quarantine + lặp: 0.

## Không mất giao dịch

So 56 (nguồn, ngày); lệch: 5.

| Nguồn | Ngày | Vào hệ thống | Đã phát |
|---|---|---|---|
| A | 2018-09-22 | 96596 | 96612 |
| A | 2018-09-24 | 95715 | 95724 |
| B | 2018-09-24 | 82722 | 82730 |
| B | 2018-09-26 | 82080 | 82081 |
| B | 2018-09-28 | 82251 | 82262 |

Nhãn ở bronze: 22 ngày, lệch 2 ngày.

| Ngày nhãn | Ở bronze | Giao dịch gian lận 7 ngày trước |
|---|---|---|
| 2018-09-20 | 4804 | 4799 |
| 2018-09-25 | 4929 | 4927 |

## Mô hình

| Nguồn | Phiên bản | PR-AUC | CP@100 | Dòng huấn luyện | Gian lận | Dòng kiểm tra | Thời gian (giây) |
|---|---|---|---|---|---|---|---|
| A | day160 | 0.596 | 0.9886 | 5799622 | 51504 | 675928 | 411 |
| A | day167 | 0.5943 | 0.9814 | 5801230 | 51473 | 676600 | 421 |
| A | day174 | 0.6006 | 0.9671 | 5800068 | 51536 | 675584 | 413 |
| A | day181 | 0.614 | 0.9829 | 5801005 | 51660 | 676954 | 370 |
| B | day160 | 0.9868 | 1 | 4913923 | 240611 | 573471 | 517 |
| B | day167 | 0.9868 | 1 | 4915298 | 240543 | 573082 | 515 |
| B | day174 | 0.9882 | 1 | 4914630 | 240580 | 574174 | 547 |
| B | day181 | 0.9875 | 1 | 4915331 | 240750 | 573797 | 478 |

## Tài nguyên từng Pod (kubectl top, mỗi 60 giây)

| Nhóm | Mẫu | CPU trung vị (vCPU) | CPU lớn nhất (vCPU) | Bộ nhớ trung vị (MiB) | Bộ nhớ lớn nhất (MiB) |
|---|---|---|---|---|---|
| Kafka | 401 | 0.08 | 1.24 | 1231 | 1262 |
| MongoDB | 401 | 0.37 | 1.65 | 1058 | 1255 |
| Tác vụ 1: driver | 76 | 0.34 | 1.58 | 884 | 1322 |
| Tác vụ 1: executor | 132 | 0.62 | 1.19 | 2100 | 2686 |
| Tác vụ 2: driver | 76 | 0.02 | 1.51 | 1336 | 1502 |
| Tác vụ 2: executor | 152 | 1.07 | 1.41 | 2572 | 2653 |
| bộ điều phối | 137 | 0 | 0 | 38 | 38 |
| dashboard | 137 | 0.02 | 0.26 | 43 | 449 |
| khác | 685 | 0 | 0.67 | 37 | 310 |
| stream: driver | 137 | 0.63 | 0.95 | 2088 | 2399 |
| stream: executor | 264 | 0.81 | 1.35 | 2673 | 2816 |

## Mở rộng ngang (Batch Layer)

| Job | Executor | Mã | Tổng (giây, gồm khởi động pod) | Trong driver (giây) | Chi tiết |
|---|---|---|---|---|---|
| daily.py | 1 | 0 | 200.4 | 180 | terminal=104 normalize=18 hourly=5 features=42 mismatch=3 stats=7 late=3 cleanup=0 |
| daily.py | 1 | 0 | 205.4 | 187 | terminal=111 normalize=17 hourly=5 features=41 mismatch=3 stats=7 late=3 cleanup=0 |
| daily.py | 2 | 0 | 135.2 | 119 | terminal=63 normalize=16 hourly=5 features=27 mismatch=2 stats=5 late=2 cleanup=0 |
| daily.py | 2 | 0 | 135.2 | 119 | terminal=62 normalize=16 hourly=5 features=28 mismatch=2 stats=5 late=2 cleanup=0 |
| daily.py | 4 | 0 | 110.2 | 89 | terminal=39 normalize=16 hourly=5 features=23 mismatch=1 stats=5 late=2 cleanup=0 |
| daily.py | 4 | 0 | 110.2 | 90 | terminal=38 normalize=16 hourly=5 features=24 mismatch=1 stats=5 late=2 cleanup=0 |
| train.py | 1 | 0 | 1718 | A 722, B 977 | dòng huấn luyện A 5801005, B 4915331 |
| train.py | 2 | 0 | 851.5 | A 366, B 465 | dòng huấn luyện A 5801005, B 4915331 |
| train.py | 4 | 0 | 485.9 | A 211, B 259 | dòng huấn luyện A 5801005, B 4915331 |

![lag.png](lag.png)
![daily.png](daily.png)
![models.png](models.png)
