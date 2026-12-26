# GO-MO Lambda V2 · Benchmark hệ thống

[Kiến trúc](../PHAN_RA_KIEN_TRUC_GO_MO.md) · [Bảng số liệu CSV](runs.csv) · [Biểu đồ SVG](timings.svg) · [Mã tổng hợp](../tests/cleanlab/benchmark_v2.py)

**V2 xử lý 799.020 bản ghi trong 10 phút 20 giây ở lượt trung vị**, tương đương **1.289 bản ghi/giây** trên máy thử. Cả 5 lượt có đủ bằng chứng đều kết thúc với 24 vị trí Kafka hết tồn đọng và 3/3 giờ đối chiếu khớp. Thời gian toàn lượt dao động từ 9 phút 38 giây đến 17 phút 43 giây.

![So sánh thời gian theo mốc xử lý của năm lượt V2](timings.svg)

## Phương pháp

- **Môi trường** — Windows, WSL2 `GO-MO-R1-LAB` cách ly, Kafka KRaft riêng theo lượt, HDFS, Hive, SQLite và MySQL. Các lượt diễn ra ngày 23–24/12/2026 ở những trạng thái triển khai khác nhau. Chỉ `e2e4355` kiểm tra sau khi gỡ P0 và khởi động nguội V2.
- **Tải** — M13 mô phỏng tăng tốc cùng 4.439 ID, cùng thứ tự và checkpoint, từ 09:00 đến 11:59 UTC ngày 10/01/2022. Mỗi phút có một bản ghi cho mỗi ID. Đây là ba giờ dữ liệu mô phỏng, không phải ba giờ chạy theo đồng hồ hay số đo trực tiếp từ Madrid.
- **Mẫu** — 5 lượt hoàn tất có biên nhận `sealed.json` và dữ liệu kiểm chứng trên máy. Lượt lỗi `e2e3108` thiếu biên nhận cuối, sau đó đã chạy lại thành `e2e7325`. Không dùng 5 lượt được chọn để tính tỷ lệ thành công của mọi lần khởi chạy.
- **Phương pháp** — kiểm tra ngoại tuyến các biên nhận và tính lại số liệu M17 từ nhật ký phân vùng. Không phát sinh lượt tải mới. Dữ liệu đính kèm cho phép xem kết quả ngay cả khi chưa cài WSL.

## Kết quả từng lượt

| Lượt | Bối cảnh | Toàn lượt (s) | Bản ghi/s | Hệ số phát lại | W1 p95 (ms) | Suy luận (ms) | API p95 (ms) |
|---|---|---:|---:|---:|---:|---:|---:|
| `e2e8905` | LAB ban đầu | 783,2 | 1.020 | 13,79× | 1.287,4 | 841,5 | 29,25 |
| `e2e7325` | Chạy lại sau lỗi | 1.062,7 | 752 | 10,16× | 2.450,9 | 786,4 | 30,41 |
| `e2e8379` | Demo V2 trên D | 595,6 | 1.341 | 18,13× | 252,0 | 842,6 | 29,30 |
| `e2e1080` | P0 đã tắt | 577,6 | 1.383 | 18,70× | 272,9 | 996,5 | 31,43 |
| `e2e4355` | Sau khởi động nguội | 619,9 | 1.289 | 17,42× | 296,1 | 930,0 | 30,98 |
| **Trung vị** | **5 lượt** | **619,9** | **1.289** | **17,42×** | **296,1** | **842,6** | **30,41** |

- Toàn lượt = `sealed.at − baseline.at`. Khoảng này gồm các bước xử lý, chờ và kiểm chứng bên trong lượt. Thời gian bật WSL, chờ trong hàng đợi và chờ giao diện chuyển sang bản mới nằm ngoài phép đo.
- Tốc độ quy đổi = 799.020 / số giây toàn lượt. Hệ số phát lại = 10.800 / số giây toàn lượt. Hai chỉ số này mô tả tải cố định, chưa đo được công suất tối đa hoặc tốc độ duy trì 24/7.
- [W1 p95](../lambda2/p8/e2e/stream.py#L78) đo đoạn xử lý một phút cho toàn mạng, không bao gồm độ trễ từ cảm biến đến trình duyệt. [Suy luận](../M15/window.py#L157) đo một lần gọi `predict_at` sau khi đã ghép đủ W3. Độ chính xác dự báo cần một bài đánh giá riêng.
- [API M11](../lambda2/p8/e2e/dashboard.py#L136) được đo trên loopback bằng 30 lần đọc mỗi lượt, tối đa 3 luồng đồng thời, luân phiên hai cảm biến. [p95](../lambda2/p6/review.py#L22) dùng nội suy tuyến tính. Số 30,41 ms là trung vị của 5 giá trị p95. Không có đủ mẫu thô để tính p95 gộp 150 yêu cầu. Phép đo này không bao gồm thời gian vẽ trang hoặc chu kỳ cập nhật 3 giây của dashboard.

## Đối chiếu dữ liệu

M07 được đo từ `running` đến `published` trong `ticks.jsonl`. M17 đo từ mẫu đầu đến mẫu cuối. Ví dụ ở `e2e4355`, **582,2 giây là khoảng M17 giám sát**, còn 619,9 giây là thời gian toàn lượt. Hai khoảng này chồng lên nhau.

| Kiểm tra trên 5 lượt | Kết quả |
|---|---|
| M13 và G01 | 3.995.100 bản ghi qua 5 lần phát lại cùng khung thời gian. Mỗi lượt có 88 tệp Raw và ba phân vùng lần lượt nhận 272.700, 272.700, 253.620 bản ghi. |
| W1, W2 và W3 | Mỗi lượt có 180 mốc W1, 12 khung W2 và đủ 12 khung đầu vào W3. Độ phủ mô hình ghi nhận 100% trên tải mô phỏng. |
| G06 và G07 | 53.268 điểm dự báo mỗi lượt, tổng 266.340 điểm. 28 phần thông điệp Kafka cho mỗi phiên dự báo. |
| M07 và M08 | 20/20 tác vụ hoàn thành ngay lần đầu, 15/15 phép đối chiếu giờ có chênh lệch 0. |
| M17 | 640 mẫu, trong đó 98 mẫu khi Batch chạy. Kiểm tra 8 nhóm × 3 phân vùng tại từng mẫu. Tổng lag đỉnh lên đến 1.598.040 do nhiều nhóm đọc cùng dữ liệu. |
| Ngoại lệ | `e2e8905` có 2 vị trí thiếu thông tin tuổi bản ghi, đã đối chiếu lại bằng timestamp Kafka theo [quy tắc M17](../lambda2/p8/e2e/acceptance.py#L43). Bốn lượt còn lại không cần bước này. |

## Kiểm tra lại

Với bản clone Git, chạy `python -B -m unittest discover -s tests/cleanlab -p test_benchmark_v2.py` từ thư mục gốc. Hai kiểm thử đối chiếu bảng, biểu đồ, phép cộng các giai đoạn và tốc độ tính từ CSV. Bước này không cần WSL hay biên nhận riêng.

Nếu có đủ nhật ký gốc của năm lượt trong `tests/runtime/lab/`, chạy thêm `python -B tests/cleanlab/benchmark_v2.py`. Xem [đánh giá M10](m10/README.md) để kiểm tra sai số dự báo.
