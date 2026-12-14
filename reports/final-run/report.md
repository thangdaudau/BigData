# Số liệu lượt chạy (tạo lúc 2026-12-14 06:09 UTC)

## Thông lượng Speed Layer

| Micro-batch có dữ liệu | Giao dịch | Thời gian (giây thật) | Input Rate (gd/giây) | Processing Rate (gd/giây) | Lag lớn nhất (bản tin) | Lag trung vị (bản tin) |
|---|---|---|---|---|---|---|
| 24832 | 32704383 | 42305 | 773 | 794 | 18098 | 0 |

Năng lực tối đa: 1549 giao dịch/giây, tính trên 111 micro-batch đọc phần tồn trên Kafka (≥ 5000 bản tin).

## Độ trễ đầu-cuối (giây)

| Phạm vi | Giao dịch | p50 | p95 | p99 | Lớn nhất |
|---|---|---|---|---|---|
| cả lượt | 32689156 | 1.9 | 5.2 | 58.2 | 129.6 |
| cả lượt trừ khoảng hồi phục | 25679389 | 1.8 | 3.9 | 5.6 | 25.4 |
| nguồn A | 17689191 | 1.9 | 5.3 | 65.8 | 126.8 |
| nguồn B | 14999965 | 1.8 | 5.1 | 52.6 | 129.6 |

Theo giờ trong ngày mô phỏng:

| Giờ | Giao dịch | p50 | p95 | p99 | Lớn nhất |
|---|---|---|---|---|---|
| 0 | 518284 | 1.8 | 56 | 99.8 | 108.3 |
| 1 | 499262 | 1.6 | 17 | 90.7 | 101.2 |
| 2 | 614035 | 1.6 | 81.6 | 118.6 | 126.7 |
| 3 | 690838 | 1.5 | 22.8 | 94.7 | 108.8 |
| 4 | 805556 | 1.5 | 10 | 66.1 | 94.1 |
| 5 | 895190 | 1.5 | 3.7 | 6.8 | 25.8 |
| 6 | 1364885 | 1.6 | 3.8 | 7.4 | 116.1 |
| 7 | 1540859 | 1.6 | 4 | 6.6 | 13.2 |
| 8 | 1683771 | 1.7 | 4.2 | 7.6 | 123.5 |
| 9 | 1791751 | 1.9 | 4.4 | 60.7 | 119.4 |
| 10 | 1866530 | 2 | 4.6 | 42.3 | 114.1 |
| 11 | 1964983 | 2.1 | 5.8 | 52.9 | 94 |
| 12 | 2090662 | 2.1 | 5.4 | 43.7 | 126.8 |
| 13 | 2111197 | 2.1 | 5.2 | 38.8 | 62.7 |
| 14 | 2070617 | 2.1 | 6 | 66.4 | 129.6 |
| 15 | 1955202 | 2 | 5.4 | 38.5 | 64.2 |
| 16 | 1848702 | 2 | 5.8 | 28.7 | 44 |
| 17 | 1676251 | 1.9 | 4.7 | 19.4 | 73.5 |
| 18 | 1414735 | 1.9 | 4.6 | 57.8 | 73.6 |
| 19 | 1257126 | 1.8 | 4.8 | 53.3 | 118.4 |
| 20 | 1132548 | 1.7 | 4.8 | 43.8 | 100 |
| 21 | 1042541 | 1.8 | 7.2 | 110.2 | 125.5 |
| 22 | 964275 | 1.8 | 16 | 105.4 | 118.6 |
| 23 | 889356 | 1.8 | 15.9 | 102.5 | 113.1 |

Theo ngày mô phỏng:

| Ngày | Giao dịch | p50 | p95 | p99 | Lớn nhất |
|---|---|---|---|---|---|
| 2018-04-01 | 177506 | 1.1 | 1.6 | 1.9 | 4.8 |
| 2018-04-02 | 179205 | 1.2 | 1.7 | 2 | 2.5 |
| 2018-04-03 | 178548 | 1.2 | 1.8 | 2.1 | 2.7 |
| 2018-04-04 | 178460 | 1.2 | 2 | 2.5 | 3.2 |
| 2018-04-05 | 179296 | 1.2 | 1.9 | 2.1 | 2.5 |
| 2018-04-06 | 178665 | 1.2 | 1.9 | 2.3 | 2.8 |
| 2018-04-07 | 178925 | 1.2 | 2 | 2.4 | 3 |
| 2018-04-08 | 178632 | 1.2 | 1.8 | 2.1 | 2.4 |
| 2018-04-09 | 179003 | 1.2 | 1.8 | 2.1 | 2.6 |
| 2018-04-10 | 178389 | 1.3 | 2.1 | 2.4 | 2.7 |
| 2018-04-11 | 179231 | 1.3 | 2 | 2.2 | 2.6 |
| 2018-04-12 | 178319 | 1.3 | 2.2 | 2.6 | 3 |
| 2018-04-13 | 179269 | 1.3 | 2.3 | 2.6 | 3.2 |
| 2018-04-14 | 178208 | 21.7 | 66.5 | 72 | 73.6 |
| 2018-04-15 | 178921 | 1.5 | 2.4 | 2.7 | 3.1 |
| 2018-04-16 | 179076 | 1.4 | 2.2 | 2.5 | 2.8 |
| 2018-04-17 | 178462 | 1.4 | 2.3 | 2.6 | 2.9 |
| 2018-04-18 | 178520 | 1.4 | 2.2 | 2.5 | 2.8 |
| 2018-04-19 | 178548 | 1.4 | 2.2 | 2.4 | 2.8 |
| 2018-04-20 | 177945 | 1.3 | 2.2 | 2.4 | 2.6 |
| 2018-04-21 | 179166 | 1.4 | 2.3 | 2.6 | 3 |
| 2018-04-22 | 178633 | 1.4 | 2.4 | 2.6 | 3 |
| 2018-04-23 | 178664 | 1.4 | 2.3 | 2.6 | 2.9 |
| 2018-04-24 | 179070 | 1.4 | 2.4 | 2.7 | 3.3 |
| 2018-04-25 | 179379 | 1.4 | 2.4 | 2.7 | 3.2 |
| 2018-04-26 | 178147 | 1.4 | 2.5 | 2.8 | 3.2 |
| 2018-04-27 | 178424 | 1.5 | 2.5 | 2.8 | 3.1 |
| 2018-04-28 | 179032 | 1.5 | 2.5 | 2.8 | 3.1 |
| 2018-04-29 | 178998 | 1.5 | 2.5 | 2.8 | 3.1 |
| 2018-04-30 | 178548 | 2 | 7 | 10.3 | 11.9 |
| 2018-05-01 | 178785 | 1.7 | 3 | 3.5 | 3.9 |
| 2018-05-02 | 179323 | 1.8 | 3.1 | 3.5 | 4.2 |
| 2018-05-03 | 178496 | 1.7 | 3 | 3.3 | 3.7 |
| 2018-05-04 | 178797 | 1.7 | 2.9 | 3.4 | 4.1 |
| 2018-05-05 | 179232 | 1.7 | 3 | 3.9 | 4.8 |
| 2018-05-06 | 178464 | 1.8 | 3 | 3.4 | 4.1 |
| 2018-05-07 | 178551 | 2.2 | 4.5 | 6.1 | 7.2 |
| 2018-05-08 | 178429 | 1.8 | 3.2 | 3.8 | 5.2 |
| 2018-05-09 | 177551 | 1.8 | 3.2 | 3.7 | 4.2 |
| 2018-05-10 | 179492 | 1.8 | 3 | 3.3 | 3.7 |
| 2018-05-11 | 178508 | 1.8 | 3 | 3.3 | 3.7 |
| 2018-05-12 | 178900 | 1.7 | 2.9 | 3.2 | 3.7 |
| 2018-05-13 | 178063 | 1.8 | 3.1 | 3.5 | 4.2 |
| 2018-05-14 | 179235 | 2.2 | 4.8 | 5.7 | 6.8 |
| 2018-05-15 | 178148 | 2 | 4.7 | 6.6 | 8.4 |
| 2018-05-16 | 168403 | 1.8 | 3 | 3.4 | 4 |
| 2018-05-17 | 188800 | 2.2 | 19.7 | 31.2 | 34.9 |
| 2018-05-18 | 179090 | 1.9 | 3.1 | 3.6 | 4.1 |
| 2018-05-19 | 179052 | 1.8 | 2.9 | 3.3 | 3.8 |
| 2018-05-20 | 178598 | 1.8 | 3.1 | 3.5 | 4 |
| 2018-05-21 | 178646 | 2.1 | 4.1 | 5 | 6.2 |
| 2018-05-22 | 178811 | 2.1 | 4.1 | 4.8 | 5.4 |
| 2018-05-23 | 178799 | 1.7 | 2.9 | 3.3 | 3.8 |
| 2018-05-24 | 178083 | 1.8 | 3 | 3.5 | 4.1 |
| 2018-05-25 | 178705 | 1.7 | 2.8 | 3.3 | 4.1 |
| 2018-05-26 | 178403 | 1.7 | 3 | 3.5 | 4.1 |
| 2018-05-27 | 178723 | 1.8 | 2.9 | 3.2 | 3.8 |
| 2018-05-28 | 178577 | 2.1 | 4.1 | 4.9 | 5.4 |
| 2018-05-29 | 179367 | 2.1 | 3.9 | 4.4 | 5 |
| 2018-05-30 | 178575 | 1.8 | 3 | 3.5 | 4.5 |
| 2018-05-31 | 178582 | 1.8 | 2.9 | 3.3 | 3.8 |
| 2018-06-01 | 178956 | 1.8 | 3 | 3.4 | 4.1 |
| 2018-06-02 | 178918 | 1.8 | 3 | 3.5 | 4.1 |
| 2018-06-03 | 178579 | 1.8 | 2.9 | 3.3 | 3.8 |
| 2018-06-04 | 178450 | 2.1 | 3.9 | 4.5 | 5 |
| 2018-06-05 | 178219 | 2.1 | 4 | 4.5 | 5.1 |
| 2018-06-06 | 178430 | 2.1 | 3.8 | 4.5 | 5 |
| 2018-06-07 | 179481 | 2.2 | 3.8 | 4.2 | 4.5 |
| 2018-06-08 | 178649 | 2.4 | 4.7 | 5.4 | 5.9 |
| 2018-06-09 | 178591 | 1.9 | 3.6 | 4.3 | 5 |
| 2018-06-10 | 177883 | 2 | 3.6 | 4.1 | 4.8 |
| 2018-06-11 | 178789 | 2.2 | 3.8 | 4.9 | 6.1 |
| 2018-06-12 | 178425 | 2.5 | 4.4 | 5.2 | 5.9 |
| 2018-06-13 | 178611 | 2.3 | 4.8 | 5.9 | 6.8 |
| 2018-06-14 | 179136 | 1.9 | 3.4 | 3.9 | 4.3 |
| 2018-06-15 | 178527 | 1.9 | 3.6 | 4.1 | 4.6 |
| 2018-06-16 | 178171 | 1.9 | 3.6 | 4.2 | 4.8 |
| 2018-06-17 | 178479 | 2 | 3.6 | 4.2 | 4.8 |
| 2018-06-18 | 178442 | 2.5 | 4.4 | 5.8 | 6.7 |
| 2018-06-19 | 178777 | 2.2 | 4.5 | 5.8 | 6.7 |
| 2018-06-20 | 178000 | 2.2 | 3.8 | 5 | 6.3 |
| 2018-06-21 | 178751 | 1.9 | 3.3 | 4.5 | 5.8 |
| 2018-06-22 | 179350 | 2 | 3.7 | 4.3 | 5 |
| 2018-06-23 | 177725 | 1.9 | 3.3 | 3.8 | 4.2 |
| 2018-06-24 | 177797 | 2 | 3.5 | 3.9 | 4.3 |
| 2018-06-25 | 178714 | 2.4 | 4.2 | 4.9 | 5.5 |
| 2018-06-26 | 179173 | 2.3 | 4.5 | 5.5 | 6.3 |
| 2018-06-27 | 178620 | 2.1 | 4.1 | 5.9 | 6.8 |
| 2018-06-28 | 178296 | 2.1 | 3.7 | 4.2 | 5 |
| 2018-06-29 | 178507 | 1.9 | 3.5 | 4 | 4.5 |
| 2018-06-30 | 179396 | 1.9 | 3.7 | 4.2 | 4.9 |
| 2018-07-01 | 178554 | 1.9 | 3.6 | 4.2 | 5 |
| 2018-07-02 | 178378 | 2 | 3.4 | 3.9 | 4.4 |
| 2018-07-03 | 178197 | 2.1 | 3.8 | 4.7 | 6.1 |
| 2018-07-04 | 179070 | 2.2 | 3.7 | 4.2 | 6 |
| 2018-07-05 | 178257 | 2 | 3.5 | 5 | 6.4 |
| 2018-07-06 | 177916 | 1.8 | 3.3 | 3.9 | 4.6 |
| 2018-07-07 | 177149 | 1.8 | 3.1 | 3.7 | 4 |
| 2018-07-08 | 179847 | 1.8 | 3.3 | 3.8 | 4.5 |
| 2018-07-09 | 177853 | 2.1 | 3.5 | 4 | 4.6 |
| 2018-07-10 | 178139 | 2.1 | 4 | 5 | 6 |
| 2018-07-11 | 179649 | 2.1 | 3.5 | 4 | 5.2 |
| 2018-07-12 | 177866 | 2 | 3.4 | 4.1 | 5.6 |
| 2018-07-13 | 178863 | 1.8 | 3.3 | 3.9 | 6.4 |
| 2018-07-14 | 178651 | 1.8 | 3.3 | 3.8 | 4.4 |
| 2018-07-15 | 178675 | 1.8 | 3.3 | 3.8 | 4.7 |
| 2018-07-16 | 178666 | 2.1 | 3.9 | 4.6 | 5.4 |
| 2018-07-17 | 179307 | 1.9 | 3.2 | 4.1 | 5.4 |
| 2018-07-18 | 176867 | 2 | 3.1 | 4 | 5.3 |
| 2018-07-19 | 156464 | 31.1 | 91.6 | 103.3 | 107 |
| 2018-07-20 | 200953 | 2.4 | 49.5 | 62.4 | 67.4 |
| 2018-07-21 | 179571 | 2.1 | 3.7 | 4.2 | 5.1 |
| 2018-07-22 | 178421 | 2 | 3.5 | 4.1 | 6 |
| 2018-07-23 | 178467 | 2 | 3.5 | 4.1 | 6 |
| 2018-07-24 | 178358 | 2 | 3.5 | 4.5 | 5.2 |
| 2018-07-25 | 179026 | 2 | 3.4 | 3.9 | 4.8 |
| 2018-07-26 | 179070 | 1.9 | 3.2 | 3.8 | 6 |
| 2018-07-27 | 179279 | 1.8 | 3 | 3.5 | 6 |
| 2018-07-28 | 178756 | 1.8 | 3 | 3.4 | 3.8 |
| 2018-07-29 | 178675 | 1.8 | 2.9 | 3.5 | 4.4 |
| 2018-07-30 | 179324 | 2 | 3.4 | 3.9 | 4.8 |
| 2018-07-31 | 177804 | 2 | 3.4 | 4.9 | 6.2 |
| 2018-08-01 | 177777 | 2 | 3.4 | 3.8 | 4.5 |
| 2018-08-02 | 177875 | 1.9 | 3.2 | 3.9 | 5 |
| 2018-08-03 | 179716 | 1.8 | 3 | 3.4 | 4.9 |
| 2018-08-04 | 177947 | 1.8 | 3 | 3.5 | 3.8 |
| 2018-08-05 | 179051 | 1.8 | 2.9 | 3.3 | 3.6 |
| 2018-08-06 | 178662 | 2 | 3.5 | 4.1 | 4.5 |
| 2018-08-07 | 177917 | 2 | 3.6 | 4.6 | 6.1 |
| 2018-08-08 | 178562 | 1.9 | 11.3 | 21.8 | 25.5 |
| 2018-08-09 | 178554 | 1.6 | 2.4 | 2.7 | 3.5 |
| 2018-08-10 | 177960 | 2 | 3.3 | 3.7 | 4.2 |
| 2018-08-11 | 178111 | 2.2 | 3.4 | 3.9 | 4.5 |
| 2018-08-12 | 162963 | 5.3 | 48.7 | 54.7 | 56.8 |
| 2018-08-13 | 176359 | 3.1 | 96.4 | 102.5 | 105.6 |
| 2018-08-14 | 179602 | 11.6 | 86.1 | 96.2 | 100.2 |
| 2018-08-15 | 196042 | 8.6 | 74.3 | 84.5 | 89.5 |
| 2018-08-16 | 178625 | 4.8 | 7.4 | 8.6 | 11.1 |
| 2018-08-17 | 177904 | 4.4 | 6.7 | 7.6 | 9.2 |
| 2018-08-18 | 178880 | 3.7 | 6 | 7 | 8.3 |
| 2018-08-19 | 179337 | 3.3 | 4.8 | 5.4 | 6.4 |
| 2018-08-20 | 177534 | 4.1 | 15.1 | 19.8 | 22.6 |
| 2018-08-21 | 179148 | 4.6 | 7.9 | 13.5 | 18.4 |
| 2018-08-22 | 130557 | 5.2 | 117.3 | 123.3 | 125.5 |
| 2018-08-23 | 226415 | 13.3 | 110.4 | 118.4 | 123.5 |
| 2018-08-24 | 181189 | 3.9 | 5.8 | 6.8 | 10.4 |
| 2018-08-25 | 178443 | 3.7 | 5.5 | 6.1 | 7.3 |
| 2018-08-26 | 178771 | 3.6 | 5.2 | 6 | 8.4 |
| 2018-08-27 | 179303 | 3.6 | 5.3 | 6 | 8 |
| 2018-08-28 | 177088 | 3.6 | 5.5 | 6.7 | 8.5 |
| 2018-08-29 | 179680 | 3.6 | 5.3 | 6.2 | 7.2 |
| 2018-08-30 | 177583 | 3.2 | 5 | 5.8 | 7 |
| 2018-08-31 | 178775 | 3.4 | 5.2 | 6.1 | 7.5 |
| 2018-09-01 | 177965 | 3.3 | 46.6 | 76.3 | 91.5 |
| 2018-09-02 | 179472 | 1.8 | 51.9 | 84.7 | 94 |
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
| D1 | 17:12:44 | triển khai v0.3.5 qua Argo CD (driver stream và bộ điều phối chạy lại) | 128 | 19997 | 72.5 | 73.6 | 12: 124 |
| L1 | 19:15:09 | kubectl delete pod -n fraud stream-driver | 57 | 9912 | 34.3 | 34.9 | 44: 126 |
| L2 | 20:32:31 | kubectl delete pod -n fraud -l app=orchestrator (Tác vụ 1 ngày 65 đang chạy) | 1642 | 5033 | 5.1 | 6.8 | 64: 133 |
| L3 | 21:46:26 | kubectl delete pod -n fraud fraud-kafka-dual-role-1 | chưa hồi phục | 5087 | 4.5 | 6.8 | - |
| SP1 | 21:52:35 | AWS thu hồi máy spot replay A (i-0fe8018449d9e5576); chạy lại 21:53:25Z | 8 | 3965 | 6.7 | 6.8 | - |
| SP2 | 22:08:46 | AWS thu hồi máy spot replay A (i-0fe8018449d9e5576); chạy lại 22:09:25Z | 2516 | 4979 | 4.3 | 6.4 | - |
| L4 | 23:03:20 | kubectl delete pod -n fraud fraud-mongo-0 (primary) | 140 | 3557 | 4.7 | 5.4 | - |
| D2 | 23:14:43 | triển khai v0.3.6 qua Argo CD (sửa biểu đồ dashboard; driver stream và bộ điều phối chạy lại) | 186 | 19998 | 103.3 | 107 | - |
| L5 | 00:29:56 | dừng máy worker ip-172-31-42-129 (i-0f53361e068d63366) 10 phút | 52 | 12673 | 24.9 | 25.5 | - |
| D3 | 00:46:20 | triển khai v0.3.7 (Speed Layer trên executor; coreRequest 1 lúc 00:46:20Z | 1445 | 29373 | 95.8 | 105.6 | - |
| D4 | 01:24:20 | triển khai v0.3.8 (Speed Layer chia giao dịch theo khách một lần) | 213 | 19998 | 123 | 125.5 | - |
| L6 | 01:53:16 | dừng máy phát A (i-0fe8018449d9e5576) 2 phút | 0 | - | - | - | - |
| D5 | 02:02:58 | triển khai v0.3.9 (Speed Layer tính đặc trưng trong từng partition; overhead executor 1536 MiB) | 113 | 19998 | 90.2 | 94 | 152: 165 |
| SP3 | 03:17:19 | AWS thu hồi máy spot replay A (i-0fe8018449d9e5576); chạy lại 03:18:41Z | 116 | 2388 | 4 | 4.5 | 171: 185 |
| L7 | 03:25:42 | dừng máy worker ip-172-31-42-129 (i-0f53361e068d63366) 10 phút (lặp lại L5 trên v0.3.9) | 158 | 19997 | 126.3 | 129.6 | 172: 171, 173: 157 |
| SP4 | 03:31:19 | AWS thu hồi máy spot replay A (i-0fe8018449d9e5576) và replay B (i-07e9f7c6e80aa59f3); chạy lại 03:34:10Z | 309 | 11192 | 13.2 | 15.7 | 174: 167, 175: 191 |
| SP5 | 03:46:25 | AWS thu hồi máy spot replay A (i-0fe8018449d9e5576) và replay B (i-07e9f7c6e80aa59f3); ap-southeast-1a hết chỗ (capacity-not-available) | chưa hồi phục | 4368 | 2.7 | 6.1 | 177: 183, 178: 173, 179: 173, 180: 169, 181: 169 |
| R1 | 03:52:49 | bộ phát lại A và B chạy tiếp trên control plane (hủy yêu cầu spot của hai máy phát) | 10 | 4368 | 5.9 | 6.1 | - |

## Tác vụ 1, chất lượng tích hợp, nhất quán đặc trưng

Hạn: cả tác vụ 226 giây, đặc trưng terminal 196 giây kể từ khi ngày đóng. `tổng` tính từ log bộ điều phối (gồm khởi động pod), `driver` là `batch_seconds` của nguồn B.

| Ngày | Ngày lịch | Tổng (giây) | Driver (giây) | Terminal sẵn sàng (giây) | Lệch A | Lệch B | Lặp | Đến trễ | Từng bước (giây, nguồn B) |
|---|---|---|---|---|---|---|---|---|---|
| 0 | 2018-04-01 | - | 60 | - | 0 | 0 | 0 | 0 | terminal=4 normalize=23 hourly=16 features=10 mismatch=5 stats=2 late=0 cleanup=0 |
| 1 | 2018-04-02 | - | 66 | - | 0 | 0 | 0 | 0 | terminal=4 normalize=25 hourly=16 features=13 mismatch=5 stats=2 late=2 cleanup=0 |
| 2 | 2018-04-03 | - | 68 | - | 0 | 0 | 0 | 0 | terminal=4 normalize=25 hourly=17 features=14 mismatch=6 stats=2 late=3 cleanup=0 |
| 3 | 2018-04-04 | - | 68 | - | 0 | 0 | 0 | 0 | terminal=4 normalize=26 hourly=17 features=13 mismatch=5 stats=2 late=2 cleanup=0 |
| 4 | 2018-04-05 | - | 68 | - | 0 | 0 | 0 | 0 | terminal=4 normalize=23 hourly=17 features=15 mismatch=5 stats=2 late=2 cleanup=0 |
| 5 | 2018-04-06 | - | 70 | - | 0 | 0 | 0 | 0 | terminal=4 normalize=25 hourly=18 features=14 mismatch=6 stats=2 late=2 cleanup=0 |
| 6 | 2018-04-07 | - | 71 | - | 0 | 0 | 0 | 0 | terminal=6 normalize=23 hourly=16 features=17 mismatch=5 stats=2 late=2 cleanup=0 |
| 7 | 2018-04-08 | - | 77 | - | 0 | 0 | 0 | 0 | terminal=19 normalize=18 hourly=16 features=14 mismatch=5 stats=4 late=2 cleanup=0 |
| 8 | 2018-04-09 | - | 85 | - | 0 | 0 | 0 | 0 | terminal=23 normalize=18 hourly=16 features=16 mismatch=6 stats=4 late=2 cleanup=0 |
| 9 | 2018-04-10 | - | 84 | - | 0 | 0 | 0 | 0 | terminal=21 normalize=18 hourly=15 features=20 mismatch=5 stats=4 late=2 cleanup=1 |
| 10 | 2018-04-11 | - | 85 | - | 0 | 0 | 0 | 0 | terminal=22 normalize=18 hourly=17 features=17 mismatch=5 stats=5 late=2 cleanup=1 |
| 11 | 2018-04-12 | - | 86 | - | 0 | 0 | 0 | 0 | terminal=23 normalize=19 hourly=16 features=17 mismatch=6 stats=4 late=3 cleanup=1 |
| 12 | 2018-04-13 | 124 | 85 | 64 | 0 | 0 | 0 | 0 | terminal=27 normalize=17 hourly=15 features=17 mismatch=5 stats=3 late=2 cleanup=1 |
| 13 | 2018-04-14 | 110 | 88 | 44 | 0 | 0 | 0 | 0 | terminal=23 normalize=20 hourly=16 features=19 mismatch=5 stats=4 late=2 cleanup=1 |
| 14 | 2018-04-15 | 108 | 84 | 45 | 0 | 0 | 0 | 0 | terminal=22 normalize=17 hourly=16 features=18 mismatch=5 stats=4 late=3 cleanup=1 |
| 15 | 2018-04-16 | 106 | 84 | 44 | 0 | 0 | 0 | 0 | terminal=23 normalize=16 hourly=15 features=20 mismatch=5 stats=4 late=3 cleanup=1 |
| 16 | 2018-04-17 | 108 | 87 | 44 | 0 | 0 | 0 | 0 | terminal=24 normalize=18 hourly=15 features=20 mismatch=5 stats=4 late=2 cleanup=1 |
| 17 | 2018-04-18 | 108 | 86 | 45 | 0 | 0 | 0 | 0 | terminal=25 normalize=16 hourly=16 features=19 mismatch=6 stats=4 late=2 cleanup=2 |
| 18 | 2018-04-19 | 108 | 87 | 44 | 0 | 0 | 0 | 0 | terminal=24 normalize=17 hourly=16 features=20 mismatch=6 stats=4 late=2 cleanup=1 |
| 19 | 2018-04-20 | 112 | 90 | 46 | 0 | 0 | 0 | 0 | terminal=25 normalize=17 hourly=15 features=22 mismatch=6 stats=4 late=3 cleanup=1 |
| 20 | 2018-04-21 | 110 | 88 | 45 | 0 | 0 | 0 | 0 | terminal=25 normalize=17 hourly=16 features=20 mismatch=5 stats=4 late=2 cleanup=1 |
| 21 | 2018-04-22 | 112 | 90 | 47 | 0 | 0 | 0 | 0 | terminal=26 normalize=17 hourly=16 features=21 mismatch=5 stats=4 late=2 cleanup=1 |
| 22 | 2018-04-23 | 116 | 94 | 48 | 0 | 0 | 0 | 0 | terminal=27 normalize=17 hourly=16 features=23 mismatch=5 stats=4 late=2 cleanup=1 |
| 23 | 2018-04-24 | 116 | 94 | 48 | 0 | 0 | 0 | 0 | terminal=27 normalize=16 hourly=16 features=24 mismatch=5 stats=4 late=3 cleanup=1 |
| 24 | 2018-04-25 | 116 | 94 | 48 | 0 | 0 | 0 | 0 | terminal=27 normalize=17 hourly=17 features=23 mismatch=5 stats=4 late=2 cleanup=2 |
| 25 | 2018-04-26 | 114 | 92 | 48 | 0 | 0 | 0 | 0 | terminal=27 normalize=16 hourly=16 features=23 mismatch=5 stats=4 late=2 cleanup=1 |
| 26 | 2018-04-27 | 116 | 93 | 47 | 0 | 0 | 0 | 0 | terminal=26 normalize=18 hourly=16 features=24 mismatch=5 stats=4 late=2 cleanup=2 |
| 27 | 2018-04-28 | 120 | 99 | 49 | 0 | 0 | 0 | 0 | terminal=29 normalize=19 hourly=16 features=25 mismatch=5 stats=4 late=3 cleanup=2 |
| 28 | 2018-04-29 | 126 | 102 | 54 | 0 | 0 | 0 | 0 | terminal=32 normalize=16 hourly=17 features=26 mismatch=6 stats=4 late=2 cleanup=2 |
| 29 | 2018-04-30 | 122 | 99 | 51 | 0 | 0 | 0 | 0 | terminal=29 normalize=17 hourly=16 features=26 mismatch=5 stats=4 late=2 cleanup=1 |
| 30 | 2018-05-01 | 122 | 99 | 51 | 0 | 0 | 0 | 0 | terminal=30 normalize=17 hourly=16 features=26 mismatch=5 stats=4 late=2 cleanup=1 |
| 31 | 2018-05-02 | 126 | 103 | 52 | 0 | 0 | 0 | 0 | terminal=30 normalize=19 hourly=16 features=27 mismatch=6 stats=4 late=3 cleanup=1 |
| 32 | 2018-05-03 | 122 | 100 | 51 | 0 | 0 | 0 | 0 | terminal=30 normalize=16 hourly=17 features=26 mismatch=6 stats=4 late=2 cleanup=1 |
| 33 | 2018-05-04 | 120 | 99 | 49 | 0 | 0 | 0 | 0 | terminal=30 normalize=17 hourly=16 features=26 mismatch=5 stats=4 late=2 cleanup=2 |
| 34 | 2018-05-05 | 124 | 102 | 52 | 0 | 0 | 0 | 0 | terminal=31 normalize=18 hourly=16 features=27 mismatch=5 stats=4 late=2 cleanup=2 |
| 35 | 2018-05-06 | 128 | 107 | 52 | 0 | 0 | 0 | 0 | terminal=33 normalize=18 hourly=19 features=27 mismatch=6 stats=4 late=2 cleanup=2 |
| 36 | 2018-05-07 | 124 | 102 | 54 | 0 | 0 | 0 | 0 | terminal=32 normalize=16 hourly=16 features=26 mismatch=5 stats=4 late=2 cleanup=1 |
| 37 | 2018-05-08 | 124 | 102 | 52 | 0 | 0 | 0 | 0 | terminal=32 normalize=18 hourly=16 features=26 mismatch=5 stats=5 late=2 cleanup=2 |
| 38 | 2018-05-09 | 126 | 103 | 54 | 0 | 0 | 0 | 0 | terminal=32 normalize=18 hourly=16 features=26 mismatch=5 stats=4 late=2 cleanup=1 |
| 39 | 2018-05-10 | 126 | 104 | 54 | 0 | 0 | 0 | 0 | terminal=33 normalize=17 hourly=16 features=27 mismatch=5 stats=4 late=3 cleanup=2 |
| 40 | 2018-05-11 | 126 | 103 | 55 | 0 | 0 | 0 | 0 | terminal=33 normalize=17 hourly=17 features=25 mismatch=5 stats=4 late=2 cleanup=2 |
| 41 | 2018-05-12 | 126 | 104 | 54 | 0 | 0 | 0 | 0 | terminal=32 normalize=16 hourly=17 features=27 mismatch=6 stats=4 late=2 cleanup=1 |
| 42 | 2018-05-13 | 130 | 109 | 56 | 0 | 0 | 0 | 0 | terminal=36 normalize=19 hourly=17 features=26 mismatch=5 stats=4 late=2 cleanup=1 |
| 43 | 2018-05-14 | 124 | 103 | 53 | 0 | 0 | 0 | 0 | terminal=33 normalize=17 hourly=16 features=26 mismatch=5 stats=4 late=2 cleanup=2 |
| 44 | 2018-05-15 | 126 | 104 | 54 | 0 | 0 | 0 | 0 | terminal=33 normalize=17 hourly=16 features=26 mismatch=6 stats=4 late=2 cleanup=1 |
| 45 | 2018-05-16 | 122 | 99 | 52 | 0 | 0 | 0 | 0 | terminal=32 normalize=15 hourly=17 features=25 mismatch=5 stats=4 late=2 cleanup=2 |
| 46 | 2018-05-17 | 120 | 100 | 52 | 0 | 0 | 0 | 0 | terminal=33 normalize=17 hourly=16 features=25 mismatch=5 stats=4 late=2 cleanup=1 |
| 47 | 2018-05-18 | 120 | 99 | 51 | 0 | 0 | 0 | 0 | terminal=31 normalize=16 hourly=16 features=25 mismatch=5 stats=4 late=2 cleanup=2 |
| 48 | 2018-05-19 | 120 | 99 | 49 | 0 | 0 | 0 | 0 | terminal=30 normalize=16 hourly=17 features=25 mismatch=6 stats=4 late=2 cleanup=2 |
| 49 | 2018-05-20 | 130 | 108 | 56 | 0 | 0 | 0 | 0 | terminal=35 normalize=17 hourly=17 features=27 mismatch=6 stats=5 late=2 cleanup=1 |
| 50 | 2018-05-21 | 126 | 105 | 55 | 0 | 0 | 0 | 0 | terminal=35 normalize=18 hourly=16 features=25 mismatch=5 stats=4 late=2 cleanup=2 |
| 51 | 2018-05-22 | 120 | 100 | 51 | 0 | 0 | 0 | 0 | terminal=32 normalize=17 hourly=16 features=25 mismatch=5 stats=4 late=2 cleanup=2 |
| 52 | 2018-05-23 | 116 | 96 | 51 | 0 | 0 | 0 | 0 | terminal=32 normalize=13 hourly=16 features=24 mismatch=5 stats=4 late=2 cleanup=1 |
| 53 | 2018-05-24 | 120 | 100 | 52 | 0 | 0 | 0 | 0 | terminal=33 normalize=17 hourly=16 features=24 mismatch=5 stats=4 late=2 cleanup=2 |
| 54 | 2018-05-25 | 116 | 96 | 51 | 0 | 0 | 0 | 0 | terminal=32 normalize=15 hourly=16 features=23 mismatch=5 stats=4 late=2 cleanup=1 |
| 55 | 2018-05-26 | 120 | 100 | 52 | 0 | 0 | 0 | 0 | terminal=33 normalize=17 hourly=16 features=24 mismatch=5 stats=4 late=2 cleanup=1 |
| 56 | 2018-05-27 | 128 | 107 | 56 | 0 | 0 | 0 | 0 | terminal=36 normalize=16 hourly=17 features=27 mismatch=5 stats=5 late=2 cleanup=2 |
| 57 | 2018-05-28 | 130 | 109 | 57 | 0 | 0 | 0 | 0 | terminal=37 normalize=18 hourly=17 features=27 mismatch=6 stats=4 late=2 cleanup=2 |
| 58 | 2018-05-29 | 124 | 104 | 54 | 0 | 0 | 0 | 0 | terminal=35 normalize=16 hourly=16 features=27 mismatch=5 stats=4 late=2 cleanup=1 |
| 59 | 2018-05-30 | 124 | 102 | 55 | 0 | 0 | 0 | 0 | terminal=35 normalize=15 hourly=16 features=27 mismatch=5 stats=4 late=2 cleanup=1 |
| 60 | 2018-05-31 | 124 | 104 | 53 | 0 | 0 | 0 | 0 | terminal=34 normalize=17 hourly=17 features=25 mismatch=5 stats=4 late=2 cleanup=2 |
| 61 | 2018-06-01 | 124 | 103 | 53 | 0 | 0 | 0 | 0 | terminal=34 normalize=17 hourly=16 features=26 mismatch=6 stats=4 late=2 cleanup=2 |
| 62 | 2018-06-02 | 124 | 103 | 55 | 0 | 0 | 0 | 0 | terminal=36 normalize=15 hourly=16 features=25 mismatch=6 stats=4 late=2 cleanup=1 |
| 63 | 2018-06-03 | 132 | 112 | 57 | 0 | 0 | 0 | 0 | terminal=38 normalize=18 hourly=18 features=27 mismatch=6 stats=5 late=2 cleanup=2 |
| 64 | 2018-06-04 | 133 | 111 | 57 | 0 | 0 | 0 | 0 | terminal=37 normalize=19 hourly=16 features=29 mismatch=5 stats=4 late=2 cleanup=2 |
| 65 | 2018-06-05 | - | 109 | - | 0 | 0 | 0 | 0 | terminal=38 normalize=15 hourly=19 features=25 mismatch=5 stats=5 late=2 cleanup=2 |
| 66 | 2018-06-06 | - | 112 | - | 0 | 0 | 0 | 0 | terminal=37 normalize=17 hourly=21 features=26 mismatch=5 stats=5 late=2 cleanup=2 |
| 67 | 2018-06-07 | - | 115 | - | 0 | 0 | 0 | 0 | terminal=39 normalize=18 hourly=21 features=27 mismatch=5 stats=5 late=2 cleanup=2 |
| 68 | 2018-06-08 | - | 106 | - | 0 | 0 | 0 | 0 | terminal=37 normalize=16 hourly=17 features=26 mismatch=5 stats=5 late=2 cleanup=2 |
| 69 | 2018-06-09 | - | 106 | - | 0 | 0 | 0 | 0 | terminal=37 normalize=15 hourly=18 features=24 mismatch=5 stats=5 late=2 cleanup=1 |
| 70 | 2018-06-10 | - | 110 | - | 0 | 0 | 0 | 0 | terminal=39 normalize=15 hourly=20 features=25 mismatch=5 stats=5 late=2 cleanup=2 |
| 71 | 2018-06-11 | - | 114 | - | 0 | 0 | 0 | 0 | terminal=39 normalize=17 hourly=20 features=27 mismatch=5 stats=5 late=2 cleanup=2 |
| 72 | 2018-06-12 | - | 112 | - | 0 | 0 | 0 | 0 | terminal=41 normalize=19 hourly=18 features=24 mismatch=5 stats=4 late=2 cleanup=1 |
| 73 | 2018-06-13 | - | 108 | - | 0 | 0 | 0 | 0 | terminal=38 normalize=17 hourly=16 features=25 mismatch=6 stats=5 late=2 cleanup=2 |
| 74 | 2018-06-14 | - | 109 | - | 0 | 0 | 0 | 0 | terminal=39 normalize=16 hourly=17 features=27 mismatch=5 stats=4 late=2 cleanup=2 |
| 75 | 2018-06-15 | - | 108 | - | 0 | 0 | 0 | 0 | terminal=40 normalize=16 hourly=17 features=24 mismatch=6 stats=4 late=2 cleanup=1 |
| 76 | 2018-06-16 | - | 111 | - | 0 | 0 | 0 | 0 | terminal=39 normalize=17 hourly=17 features=26 mismatch=5 stats=5 late=2 cleanup=2 |
| 77 | 2018-06-17 | - | 119 | - | 0 | 0 | 0 | 0 | terminal=43 normalize=18 hourly=20 features=25 mismatch=6 stats=5 late=2 cleanup=3 |
| 78 | 2018-06-18 | - | 117 | - | 0 | 0 | 0 | 0 | terminal=43 normalize=15 hourly=20 features=27 mismatch=5 stats=6 late=2 cleanup=2 |
| 79 | 2018-06-19 | - | 117 | - | 0 | 0 | 0 | 0 | terminal=42 normalize=18 hourly=20 features=26 mismatch=5 stats=5 late=2 cleanup=2 |
| 80 | 2018-06-20 | - | 106 | - | 0 | 0 | 0 | 0 | terminal=39 normalize=15 hourly=17 features=24 mismatch=5 stats=4 late=2 cleanup=2 |
| 81 | 2018-06-21 | - | 113 | - | 0 | 0 | 0 | 0 | terminal=40 normalize=18 hourly=17 features=26 mismatch=5 stats=5 late=2 cleanup=1 |
| 82 | 2018-06-22 | - | 109 | - | 0 | 0 | 0 | 0 | terminal=40 normalize=17 hourly=16 features=24 mismatch=6 stats=4 late=2 cleanup=1 |
| 83 | 2018-06-23 | - | 109 | - | 0 | 0 | 0 | 0 | terminal=41 normalize=17 hourly=17 features=24 mismatch=5 stats=4 late=2 cleanup=2 |
| 84 | 2018-06-24 | - | 117 | - | 0 | 0 | 0 | 0 | terminal=41 normalize=17 hourly=20 features=27 mismatch=5 stats=5 late=2 cleanup=2 |
| 85 | 2018-06-25 | - | 117 | - | 0 | 0 | 0 | 0 | terminal=45 normalize=16 hourly=21 features=24 mismatch=6 stats=5 late=2 cleanup=2 |
| 86 | 2018-06-26 | - | 110 | - | 0 | 0 | 0 | 0 | terminal=44 normalize=14 hourly=18 features=23 mismatch=5 stats=5 late=2 cleanup=2 |
| 87 | 2018-06-27 | - | 108 | - | 0 | 0 | 104 | 0 | terminal=41 normalize=15 hourly=16 features=25 mismatch=5 stats=4 late=2 cleanup=2 |
| 88 | 2018-06-28 | - | 111 | - | 0 | 0 | 0 | 0 | terminal=43 normalize=17 hourly=15 features=26 mismatch=5 stats=4 late=2 cleanup=1 |
| 89 | 2018-06-29 | - | 111 | - | 0 | 0 | 0 | 0 | terminal=41 normalize=17 hourly=17 features=26 mismatch=5 stats=4 late=2 cleanup=2 |
| 90 | 2018-06-30 | - | 108 | - | 0 | 0 | 0 | 0 | terminal=43 normalize=17 hourly=14 features=24 mismatch=5 stats=4 late=2 cleanup=1 |
| 91 | 2018-07-01 | - | 115 | - | 0 | 0 | 389 | 0 | terminal=44 normalize=15 hourly=18 features=25 mismatch=5 stats=5 late=2 cleanup=2 |
| 92 | 2018-07-02 | - | 118 | - | 0 | 0 | 0 | 0 | terminal=45 normalize=15 hourly=20 features=26 mismatch=6 stats=5 late=2 cleanup=2 |
| 93 | 2018-07-03 | - | 116 | - | 0 | 0 | 0 | 0 | terminal=44 normalize=17 hourly=18 features=25 mismatch=5 stats=5 late=2 cleanup=2 |
| 94 | 2018-07-04 | - | 111 | - | 0 | 0 | 0 | 0 | terminal=42 normalize=17 hourly=15 features=26 mismatch=5 stats=5 late=2 cleanup=1 |
| 95 | 2018-07-05 | - | 109 | - | 0 | 0 | 0 | 0 | terminal=42 normalize=16 hourly=15 features=24 mismatch=6 stats=5 late=2 cleanup=2 |
| 96 | 2018-07-06 | - | 111 | - | 0 | 0 | 0 | 0 | terminal=43 normalize=16 hourly=15 features=26 mismatch=6 stats=5 late=2 cleanup=2 |
| 97 | 2018-07-07 | - | 114 | - | 0 | 0 | 0 | 0 | terminal=44 normalize=15 hourly=16 features=27 mismatch=5 stats=5 late=2 cleanup=2 |
| 98 | 2018-07-08 | - | 115 | - | 0 | 0 | 0 | 0 | terminal=44 normalize=16 hourly=18 features=26 mismatch=5 stats=5 late=2 cleanup=2 |
| 99 | 2018-07-09 | - | 118 | - | 0 | 0 | 0 | 0 | terminal=44 normalize=17 hourly=19 features=25 mismatch=6 stats=5 late=2 cleanup=2 |
| 100 | 2018-07-10 | - | 121 | - | 0 | 0 | 0 | 0 | terminal=46 normalize=16 hourly=20 features=27 mismatch=6 stats=5 late=2 cleanup=2 |
| 101 | 2018-07-11 | - | 113 | - | 0 | 0 | 0 | 0 | terminal=46 normalize=16 hourly=16 features=25 mismatch=5 stats=5 late=2 cleanup=2 |
| 102 | 2018-07-12 | - | 113 | - | 0 | 0 | 0 | 0 | terminal=43 normalize=17 hourly=16 features=26 mismatch=5 stats=5 late=2 cleanup=1 |
| 103 | 2018-07-13 | - | 112 | - | 0 | 0 | 0 | 0 | terminal=45 normalize=15 hourly=16 features=25 mismatch=5 stats=5 late=2 cleanup=2 |
| 104 | 2018-07-14 | - | 113 | - | 0 | 0 | 0 | 0 | terminal=45 normalize=16 hourly=16 features=25 mismatch=5 stats=5 late=2 cleanup=1 |
| 105 | 2018-07-15 | - | 118 | - | 0 | 0 | 0 | 0 | terminal=47 normalize=17 hourly=14 features=26 mismatch=6 stats=6 late=2 cleanup=1 |
| 106 | 2018-07-16 | - | 116 | - | 0 | 0 | 0 | 0 | terminal=47 normalize=17 hourly=14 features=26 mismatch=6 stats=5 late=2 cleanup=1 |
| 107 | 2018-07-17 | - | 112 | - | 0 | 0 | 0 | 0 | terminal=45 normalize=16 hourly=14 features=26 mismatch=5 stats=6 late=2 cleanup=2 |
| 108 | 2018-07-18 | - | 119 | - | 0 | 0 | 0 | 0 | terminal=50 normalize=16 hourly=13 features=28 mismatch=5 stats=5 late=2 cleanup=1 |
| 109 | 2018-07-19 | - | 117 | - | 0 | 0 | 0 | 0 | terminal=47 normalize=17 hourly=15 features=27 mismatch=5 stats=5 late=2 cleanup=1 |
| 110 | 2018-07-20 | - | 117 | - | 0 | 0 | 0 | 0 | terminal=46 normalize=17 hourly=13 features=27 mismatch=6 stats=5 late=2 cleanup=1 |
| 111 | 2018-07-21 | - | 117 | - | 0 | 0 | 0 | 0 | terminal=48 normalize=17 hourly=14 features=26 mismatch=5 stats=6 late=2 cleanup=1 |
| 112 | 2018-07-22 | - | 120 | - | 0 | 0 | 0 | 0 | terminal=50 normalize=17 hourly=13 features=27 mismatch=5 stats=6 late=2 cleanup=2 |
| 113 | 2018-07-23 | - | 121 | - | 0 | 0 | 0 | 0 | terminal=49 normalize=18 hourly=14 features=28 mismatch=5 stats=5 late=3 cleanup=1 |
| 114 | 2018-07-24 | - | 121 | - | 0 | 0 | 0 | 0 | terminal=51 normalize=16 hourly=14 features=28 mismatch=5 stats=6 late=2 cleanup=1 |
| 115 | 2018-07-25 | - | 119 | - | 0 | 0 | 0 | 0 | terminal=49 normalize=16 hourly=13 features=27 mismatch=6 stats=6 late=2 cleanup=2 |
| 116 | 2018-07-26 | - | 115 | - | 0 | 0 | 0 | 0 | terminal=47 normalize=16 hourly=14 features=27 mismatch=5 stats=5 late=2 cleanup=1 |
| 117 | 2018-07-27 | - | 112 | - | 0 | 0 | 0 | 0 | terminal=48 normalize=15 hourly=13 features=24 mismatch=5 stats=5 late=2 cleanup=1 |
| 118 | 2018-07-28 | - | 115 | - | 0 | 0 | 0 | 0 | terminal=49 normalize=15 hourly=13 features=26 mismatch=6 stats=5 late=2 cleanup=2 |
| 119 | 2018-07-29 | - | 120 | - | 0 | 0 | 0 | 0 | terminal=52 normalize=16 hourly=13 features=26 mismatch=6 stats=6 late=2 cleanup=1 |
| 120 | 2018-07-30 | - | 120 | - | 0 | 0 | 0 | 0 | terminal=52 normalize=16 hourly=14 features=27 mismatch=5 stats=5 late=2 cleanup=1 |
| 121 | 2018-07-31 | - | 123 | - | 0 | 0 | 0 | 0 | terminal=52 normalize=17 hourly=14 features=28 mismatch=6 stats=6 late=3 cleanup=2 |
| 122 | 2018-08-01 | - | 118 | - | 0 | 0 | 0 | 0 | terminal=50 normalize=17 hourly=13 features=26 mismatch=5 stats=6 late=2 cleanup=1 |
| 123 | 2018-08-02 | - | 116 | - | 0 | 0 | 0 | 0 | terminal=50 normalize=16 hourly=13 features=26 mismatch=5 stats=5 late=2 cleanup=1 |
| 124 | 2018-08-03 | - | 116 | - | 0 | 0 | 0 | 0 | terminal=49 normalize=17 hourly=13 features=26 mismatch=5 stats=5 late=2 cleanup=2 |
| 125 | 2018-08-04 | - | 115 | - | 0 | 0 | 0 | 0 | terminal=50 normalize=15 hourly=13 features=26 mismatch=5 stats=5 late=3 cleanup=1 |
| 126 | 2018-08-05 | - | 122 | - | 0 | 0 | 0 | 0 | terminal=52 normalize=17 hourly=13 features=29 mismatch=5 stats=5 late=2 cleanup=2 |
| 127 | 2018-08-06 | - | 124 | - | 0 | 0 | 0 | 0 | terminal=54 normalize=17 hourly=13 features=29 mismatch=6 stats=5 late=2 cleanup=2 |
| 128 | 2018-08-07 | - | 123 | - | 0 | 0 | 0 | 0 | terminal=53 normalize=18 hourly=13 features=28 mismatch=4 stats=6 late=2 cleanup=1 |
| 129 | 2018-08-08 | - | 128 | - | 0 | 0 | 0 | 0 | terminal=57 normalize=16 hourly=15 features=26 mismatch=6 stats=6 late=3 cleanup=2 |
| 130 | 2018-08-09 | - | 124 | - | 1 | 0 | 0 | 0 | terminal=52 normalize=16 hourly=16 features=27 mismatch=7 stats=5 late=2 cleanup=2 |
| 131 | 2018-08-10 | - | 124 | - | 0.9833 | 0 | 0 | 0 | terminal=50 normalize=16 hourly=18 features=27 mismatch=6 stats=5 late=2 cleanup=3 |
| 132 | 2018-08-11 | - | 127 | - | 0.647 | 0 | 0 | 0 | terminal=55 normalize=16 hourly=18 features=26 mismatch=6 stats=5 late=2 cleanup=2 |
| 133 | 2018-08-12 | - | 132 | - | 0.1046 | 0 | 0 | 0 | terminal=51 normalize=18 hourly=24 features=27 mismatch=7 stats=5 late=2 cleanup=2 |
| 134 | 2018-08-13 | - | 130 | - | 0 | 0 | 0 | 0 | terminal=51 normalize=15 hourly=25 features=25 mismatch=6 stats=6 late=2 cleanup=3 |
| 135 | 2018-08-14 | - | 128 | - | 0 | 0 | 0 | 0 | terminal=54 normalize=16 hourly=21 features=26 mismatch=6 stats=5 late=2 cleanup=2 |
| 136 | 2018-08-15 | - | 133 | - | 0 | 0 | 0 | 0 | terminal=56 normalize=17 hourly=21 features=27 mismatch=5 stats=5 late=2 cleanup=3 |
| 137 | 2018-08-16 | - | 132 | - | 0 | 0 | 0 | 0 | terminal=57 normalize=16 hourly=22 features=26 mismatch=5 stats=5 late=2 cleanup=2 |
| 138 | 2018-08-17 | - | 127 | - | 0 | 0 | 0 | 0 | terminal=55 normalize=16 hourly=18 features=27 mismatch=5 stats=5 late=2 cleanup=2 |
| 139 | 2018-08-18 | - | 130 | - | 0 | 0 | 0 | 0 | terminal=57 normalize=15 hourly=17 features=28 mismatch=5 stats=6 late=2 cleanup=2 |
| 140 | 2018-08-19 | - | 146 | - | 0 | 0 | 0 | 0 | terminal=65 normalize=17 hourly=23 features=30 mismatch=5 stats=5 late=2 cleanup=2 |
| 141 | 2018-08-20 | - | 139 | - | 0 | 0 | 0 | 0 | terminal=58 normalize=17 hourly=22 features=28 mismatch=6 stats=6 late=2 cleanup=2 |
| 142 | 2018-08-21 | - | 137 | - | 0 | 0 | 0 | 0 | terminal=60 normalize=17 hourly=16 features=31 mismatch=5 stats=6 late=3 cleanup=1 |
| 143 | 2018-08-22 | - | 148 | - | 0 | 0 | 0 | 0 | terminal=64 normalize=19 hourly=19 features=31 mismatch=7 stats=7 late=2 cleanup=2 |
| 144 | 2018-08-23 | - | 144 | - | 0 | 0 | 0 | 0 | terminal=62 normalize=17 hourly=19 features=32 mismatch=6 stats=7 late=2 cleanup=2 |
| 145 | 2018-08-24 | - | 145 | - | 0 | 0 | 0 | 0 | terminal=62 normalize=18 hourly=20 features=30 mismatch=7 stats=7 late=2 cleanup=2 |
| 146 | 2018-08-25 | - | 140 | - | 0 | 0 | 0 | 0 | terminal=63 normalize=18 hourly=19 features=28 mismatch=5 stats=6 late=2 cleanup=2 |
| 147 | 2018-08-26 | - | 147 | - | 0 | 0 | 0 | 0 | terminal=63 normalize=18 hourly=19 features=34 mismatch=6 stats=6 late=2 cleanup=2 |
| 148 | 2018-08-27 | - | 145 | - | 0 | 0 | 0 | 0 | terminal=64 normalize=17 hourly=18 features=32 mismatch=6 stats=7 late=2 cleanup=2 |
| 149 | 2018-08-28 | - | 145 | - | 0 | 0 | 0 | 0 | terminal=66 normalize=17 hourly=18 features=31 mismatch=6 stats=6 late=2 cleanup=2 |
| 150 | 2018-08-29 | - | 140 | - | 0 | 0 | 0 | 0 | terminal=64 normalize=17 hourly=18 features=29 mismatch=5 stats=6 late=2 cleanup=1 |
| 151 | 2018-08-30 | - | 133 | - | 0 | 0 | 123 | 0 | terminal=60 normalize=16 hourly=17 features=28 mismatch=5 stats=5 late=2 cleanup=1 |
| 152 | 2018-08-31 | 165 | 137 | 91 | 0 | 0 | 0 | 0 | terminal=65 normalize=17 hourly=15 features=28 mismatch=5 stats=6 late=3 cleanup=1 |
| 153 | 2018-09-01 | 161 | 137 | 84 | 0 | 0 | 0 | 0 | terminal=63 normalize=18 hourly=15 features=29 mismatch=6 stats=6 late=2 cleanup=1 |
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

So 364 (nguồn, ngày); lệch: 13.

| Nguồn | Ngày | Vào hệ thống | Đã phát |
|---|---|---|---|
| A | 2018-06-26 | 96860 | 96862 |
| A | 2018-06-27 | 96837 | 96844 |
| A | 2018-08-07 | 96720 | 96721 |
| A | 2018-08-10 | 96191 | 96193 |
| A | 2018-09-22 | 96596 | 96612 |
| A | 2018-09-24 | 95715 | 95724 |
| B | 2018-06-26 | 81624 | 81626 |
| B | 2018-06-27 | 81941 | 81942 |
| B | 2018-08-08 | 81819 | 81826 |
| B | 2018-08-11 | 81932 | 81937 |
| B | 2018-09-24 | 82722 | 82730 |
| B | 2018-09-26 | 82080 | 82081 |
| B | 2018-09-28 | 82251 | 82262 |

Nhãn ở bronze: 176 ngày, lệch 4 ngày.

| Ngày nhãn | Ở bronze | Giao dịch gian lận 7 ngày trước |
|---|---|---|
| 2018-06-27 | 4966 | 4965 |
| 2018-07-01 | 4890 | 4889 |
| 2018-09-20 | 4804 | 4799 |
| 2018-09-25 | 4929 | 4927 |

## Mô hình

| Nguồn | Phiên bản | PR-AUC | CP@100 | Dòng huấn luyện | Gian lận | Dòng kiểm tra | Thời gian (giây) |
|---|---|---|---|---|---|---|---|
| A | day027 | 0.3236 | 0.9 | 677582 | 1478 | 675635 | 98 |
| A | day034 | 0.6752 | 1 | 1354526 | 4824 | 677400 | 133 |
| A | day041 | 0.5508 | 0.7243 | 2030161 | 9612 | 676639 | 154 |
| A | day048 | 0.4359 | 0.4771 | 2707561 | 15266 | 676657 | 168 |
| A | day055 | 0.5769 | 0.91 | 3384200 | 21248 | 676974 | 208 |
| A | day062 | 0.6319 | 0.9743 | 4060857 | 27309 | 675632 | 238 |
| A | day069 | 0.6109 | 0.9871 | 4737831 | 33381 | 677897 | 267 |
| A | day076 | 0.5937 | 0.9714 | 5413463 | 39334 | 676845 | 311 |
| A | day083 | 0.5885 | 0.98 | 5801257 | 44786 | 676228 | 340 |
| A | day090 | 0.5906 | 0.98 | 5800852 | 48339 | 676264 | 340 |
| A | day097 | 0.6061 | 0.9757 | 5799984 | 50049 | 677239 | 344 |
| A | day104 | 0.6066 | 0.9814 | 5800444 | 50969 | 675499 | 335 |
| A | day111 | 0.5997 | 0.9814 | 5800198 | 51057 | 676409 | 338 |
| A | day118 | 0.599 | 0.9643 | 5799902 | 50950 | 676722 | 340 |
| A | day125 | 0.6123 | 0.98 | 5799819 | 51002 | 678320 | 444 |
| A | day132 | 0.6172 | 0.9857 | 5798971 | 50849 | 676665 | 437 |
| A | day139 | 0.5941 | 0.9843 | 5800449 | 50972 | 675754 | 404 |
| A | day146 | 0.6102 | 0.9814 | 5800236 | 51264 | 676584 | 386 |
| A | day153 | 0.6128 | 0.9871 | 5799393 | 51462 | 677977 | 405 |
| A | day160 | 0.596 | 0.9886 | 5799622 | 51504 | 675928 | 411 |
| A | day167 | 0.5943 | 0.9814 | 5801230 | 51473 | 676600 | 421 |
| A | day174 | 0.6006 | 0.9671 | 5800068 | 51536 | 675584 | 413 |
| A | day181 | 0.614 | 0.9829 | 5801005 | 51660 | 676954 | 370 |
| B | day027 | 0.9869 | 1 | 573361 | 28001 | 574313 | 107 |
| B | day034 | 0.9863 | 1 | 1148161 | 56171 | 574166 | 162 |
| B | day041 | 0.9863 | 1 | 1722474 | 84246 | 575430 | 207 |
| B | day048 | 0.9881 | 1 | 2296640 | 112438 | 573548 | 256 |
| B | day055 | 0.9872 | 1 | 2872070 | 140493 | 573633 | 289 |
| B | day062 | 0.9866 | 1 | 3445618 | 168793 | 574461 | 339 |
| B | day069 | 0.9875 | 1 | 4019251 | 196972 | 573943 | 405 |
| B | day076 | 0.9874 | 1 | 4593712 | 225353 | 573422 | 452 |
| B | day083 | 0.987 | 1 | 4922012 | 241204 | 573397 | 465 |
| B | day090 | 0.9869 | 1 | 4921202 | 242009 | 573492 | 481 |
| B | day097 | 0.9877 | 1 | 4920190 | 241702 | 573160 | 470 |
| B | day104 | 0.9871 | 1 | 4918920 | 241647 | 572781 | 438 |
| B | day111 | 0.9869 | 1 | 4918323 | 241714 | 574537 | 490 |
| B | day118 | 0.9874 | 1 | 4915804 | 241633 | 573229 | 488 |
| B | day132 | 0.9871 | 1 | 4915883 | 241475 | 572498 | 586 |
| B | day139 | 0.9873 | 1 | 4914742 | 241175 | 573264 | 516 |
| B | day146 | 0.9867 | 1 | 4914032 | 240854 | 573606 | 487 |
| B | day153 | 0.9866 | 1 | 4913945 | 240669 | 574549 | 534 |
| B | day160 | 0.9868 | 1 | 4913923 | 240611 | 573471 | 517 |
| B | day167 | 0.9868 | 1 | 4915298 | 240543 | 573082 | 515 |
| B | day174 | 0.9882 | 1 | 4914630 | 240580 | 574174 | 547 |
| B | day181 | 0.9875 | 1 | 4915331 | 240750 | 573797 | 478 |

## Tài nguyên từng Pod (kubectl top, mỗi 60 giây)

| Nhóm | Mẫu | CPU trung vị (vCPU) | CPU lớn nhất (vCPU) | Bộ nhớ trung vị (MiB) | Bộ nhớ lớn nhất (MiB) |
|---|---|---|---|---|---|
| Kafka | 2397 | 0.08 | 1.24 | 1212 | 1310 |
| MongoDB | 2398 | 0.37 | 2.03 | 950 | 1255 |
| Tác vụ 1: driver | 355 | 0.42 | 2.06 | 905 | 1371 |
| Tác vụ 1: executor | 642 | 0.71 | 1.45 | 2014 | 2721 |
| Tác vụ 2: driver | 316 | 0.02 | 1.55 | 1190 | 1502 |
| Tác vụ 2: executor | 710 | 1.06 | 1.47 | 2558 | 2653 |
| bộ điều phối | 796 | 0 | 0.03 | 37 | 72 |
| dashboard | 806 | 0.01 | 0.26 | 362 | 505 |
| khác | 4083 | 0 | 1.71 | 37 | 1473 |
| stream: driver | 799 | 0.74 | 1.55 | 2361 | 3862 |
| stream: executor | 1585 | 0.43 | 2.91 | 2473 | 2850 |

## Dữ liệu tích lũy, xuất lúc 2026-12-13 20:15:36.584000 (T_batch = 60)

| Vùng S3 | File | MiB |
|---|---|---|
| _checkpoints | 815 | 0 |
| bronze/fraud_labels | 587 | 7 |
| bronze/tx_a | 638 | 156 |
| bronze/tx_b | 636 | 205 |
| fraud-run | 6 | 0 |
| fraud-run-results | 14 | 1 |
| fraud-run-test | 8 | 0 |
| gold | 435 | 579 |
| replay-input | 366 | 614 |
| silver | 344 | 294 |

| Collection | Document | Dữ liệu (MiB) | Trên đĩa (MiB) | Index (MiB) |
|---|---|---|---|---|
| customer_hourly_batch_2018-05-02 | 172307 | 19 | 6 | 18 |
| customer_hourly_batch_2018-05-03 | 172354 | 19 | 6 | 18 |
| customer_hourly_batch_2018-05-04 | 171995 | 19 | 7 | 18 |
| customer_hourly_batch_2018-05-05 | 172177 | 19 | 7 | 17 |
| customer_hourly_batch_2018-05-06 | 171945 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-07 | 172006 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-08 | 171689 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-09 | 171421 | 19 | 7 | 17 |
| customer_hourly_batch_2018-05-10 | 172434 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-11 | 171884 | 19 | 6 | 18 |
| customer_hourly_batch_2018-05-12 | 172364 | 19 | 7 | 23 |
| customer_hourly_batch_2018-05-13 | 171564 | 19 | 7 | 24 |
| customer_hourly_batch_2018-05-14 | 172107 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-15 | 171982 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-16 | 171826 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-17 | 172142 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-18 | 172009 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-19 | 172433 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-20 | 172207 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-21 | 171500 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-22 | 172457 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-23 | 172230 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-24 | 171210 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-25 | 171783 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-26 | 171944 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-27 | 171936 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-28 | 172339 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-29 | 172573 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-30 | 171458 | 19 | 6 | 17 |
| customer_hourly_batch_2018-05-31 | 171897 | 19 | 6 | 17 |
| customer_hourly_speed_2018-05-31 | 171897 | 27 | 8 | 27 |
| customer_hourly_speed_2018-06-01 | 166208 | 26 | 8 | 27 |
| daily_metrics | 122 | 0 | 0 | 0 |
| daily_stats | 1342 | 0 | 0 | 0 |
| meta | 15 | 0 | 0 | 0 |
| scored_transactions | 568596 | 505 | 182 | 95 |
| speed_latency | 19950 | 7 | 4 | 1 |
| stream_progress | 11328 | 4 | 1 | 0 |
| terminal_features | 200000 | 56 | 23 | 42 |

## Dữ liệu tích lũy, xuất lúc 2026-12-14 04:42:17.774000 (T_batch = 181)

| Vùng S3 | File | MiB |
|---|---|---|
| _checkpoints | 816 | 0 |
| bronze/fraud_labels | 2096 | 27 |
| bronze/tx_a | 1660 | 462 |
| bronze/tx_b | 1660 | 606 |
| fraud-run | 6 | 0 |
| fraud-run-results | 53 | 22 |
| fraud-run-test | 8 | 0 |
| gold | 1528 | 1777 |
| replay-input | 366 | 614 |
| silver | 1020 | 880 |

| Collection | Document | Dữ liệu (MiB) | Trên đĩa (MiB) | Index (MiB) |
|---|---|---|---|---|
| customer_hourly_batch_2018-08-31 | 172118 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-01 | 171641 | 19 | 7 | 20 |
| customer_hourly_batch_2018-09-02 | 172189 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-03 | 171897 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-04 | 171576 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-05 | 171857 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-06 | 172065 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-07 | 171307 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-08 | 172539 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-09 | 171770 | 19 | 7 | 21 |
| customer_hourly_batch_2018-09-10 | 172814 | 19 | 7 | 19 |
| customer_hourly_batch_2018-09-11 | 171745 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-12 | 171840 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-13 | 171736 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-14 | 171994 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-15 | 171368 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-16 | 172223 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-17 | 172080 | 19 | 7 | 19 |
| customer_hourly_batch_2018-09-18 | 172000 | 19 | 7 | 18 |
| customer_hourly_batch_2018-09-19 | 171534 | 19 | 7 | 19 |
| customer_hourly_batch_2018-09-20 | 171881 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-21 | 172172 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-22 | 171851 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-23 | 171832 | 19 | 7 | 18 |
| customer_hourly_batch_2018-09-24 | 172007 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-25 | 171645 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-26 | 171833 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-27 | 172102 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-28 | 172250 | 19 | 7 | 17 |
| customer_hourly_batch_2018-09-29 | 172155 | 19 | 8 | 23 |
| customer_hourly_speed_2018-09-29 | 172155 | 27 | 8 | 21 |
| customer_hourly_speed_2018-09-30 | 172231 | 27 | 8 | 21 |
| daily_metrics | 364 | 0 | 0 | 0 |
| daily_stats | 4004 | 1 | 0 | 0 |
| meta | 50 | 0 | 0 | 0 |
| scored_transactions | 0 | 0 | 169 | 87 |
| speed_latency | 49123 | 19 | 10 | 2 |
| stream_progress | 28925 | 11 | 3 | 1 |
| terminal_features | 200000 | 56 | 23 | 52 |

## Dung lượng Kafka (kafka-log-dirs, mọi bản sao)

| Topic | Bản sao partition | Tổng (MiB) | Partition lớn nhất (MiB) |
|---|---|---|---|
| fraud_feedbacks | 9 | 455 | 51 |
| tx_a | 9 | 7958 | 888 |
| tx_b | 9 | 29604 | 3292 |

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
