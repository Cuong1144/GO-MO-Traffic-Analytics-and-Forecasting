# GO-MO Lambda V2 · Benchmark hệ thống

[Benchmark chất lượng dự báo M10](m10/README.md) đo sai số trên dữ liệu lịch sử, tách riêng khỏi phép đo hiệu năng hệ thống.

[Kiến trúc](../PHAN_RA_KIEN_TRUC_GO_MO.md) · [Bảng số liệu CSV](runs.csv) · [Biểu đồ SVG](timings.svg) · [Mã tổng hợp](../tests/cleanlab/benchmark_v2.py)

**V2 xử lý 799.020 bản ghi trong 10 phút 20 giây ở lượt trung vị**, tương đương **1.289 bản ghi/giây** trên máy thử. Cả 5 lượt có đủ bằng chứng đều kết thúc với 24 vị trí Kafka hết tồn đọng và 3/3 giờ đối chiếu khớp. Thời gian toàn lượt dao động từ 9 phút 38 giây đến 17 phút 43 giây.

![So sánh thời gian theo mốc xử lý của năm lượt V2](timings.svg)

## 1. Phạm vi đo

- **Môi trường** — Windows, WSL2 `GO-MO-R1-LAB` cách ly, Kafka KRaft riêng theo lượt, HDFS, Hive, SQLite và MySQL. Các lượt diễn ra ngày 23–24/12/2026 ở những trạng thái triển khai khác nhau. Chỉ `e2e4355` kiểm tra sau khi gỡ P0 và khởi động nguội V2.
- **Tải** — M13 mô phỏng tăng tốc cùng 4.439 ID, cùng thứ tự và checkpoint, từ 09:00 đến 11:59 UTC ngày 10/01/2022. Mỗi phút có một bản ghi cho mỗi ID. Đây là ba giờ dữ liệu mô phỏng, không phải ba giờ chạy theo đồng hồ hay số đo trực tiếp từ Madrid.
- **Mẫu** — 5 lượt hoàn tất có biên nhận `sealed.json` và dữ liệu kiểm chứng trên máy. Lượt lỗi `e2e3108` thiếu biên nhận cuối, sau đó đã chạy lại thành `e2e7325`. Không dùng 5 lượt được chọn để tính tỷ lệ thành công của mọi lần khởi chạy.
- **Phương pháp** — kiểm tra ngoại tuyến các biên nhận và tính lại số liệu M17 từ nhật ký phân vùng. Không phát sinh lượt tải mới. Dữ liệu đính kèm cho phép xem kết quả ngay cả khi chưa cài WSL.

## 2. Kết quả từng lượt

| Lượt | Bối cảnh | Toàn lượt (s) | Bản ghi/s | Hệ số phát lại | W1 p95 (ms) | Suy luận (ms) | API p95 (ms) |
|---|---|---:|---:|---:|---:|---:|---:|
| `e2e8905` | LAB ban đầu | 783,2 | 1.020 | 13,79× | 1.287,4 | 841,5 | 29,25 |
| `e2e7325` | Chạy lại sau lỗi | 1.062,7 | 752 | 10,16× | 2.450,9 | 786,4 | 30,41 |
| `e2e8379` | Demo V2 trên D | 595,6 | 1.341 | 18,13× | 252,0 | 842,6 | 29,30 |
| `e2e1080` | P0 đã tắt | 577,6 | 1.383 | 18,70× | 272,9 | 996,5 | 31,43 |
| `e2e4355` | Sau khởi động nguội | 619,9 | 1.289 | 17,42× | 296,1 | 930,0 | 30,98 |
| **Trung vị** | **5 lượt** | **619,9** | **1.289** | **17,42×** | **296,1** | **842,6** | **30,41** |

**Cách đọc các chỉ số**

- Toàn lượt = `sealed.at − baseline.at`. Khoảng này gồm các bước xử lý, chờ và kiểm chứng bên trong lượt. Thời gian bật WSL, chờ trong hàng đợi và chờ giao diện chuyển sang bản mới nằm ngoài phép đo.
- Tốc độ quy đổi = 799.020 / số giây toàn lượt. Hệ số phát lại = 10.800 / số giây toàn lượt. Hai chỉ số này mô tả tải cố định, chưa đo được công suất tối đa hoặc tốc độ duy trì 24/7.
- [W1 p95](../lambda2/p8/e2e/stream.py#L78) đo đoạn xử lý một phút cho toàn mạng, không bao gồm độ trễ từ cảm biến đến trình duyệt. [Suy luận](../M15/window.py#L157) đo một lần gọi `predict_at` sau khi đã ghép đủ W3. Độ chính xác dự báo cần một bài đánh giá riêng.
- [API M11](../lambda2/p8/e2e/dashboard.py#L136) được đo trên loopback bằng 30 lần đọc mỗi lượt, tối đa 3 luồng đồng thời, luân phiên hai cảm biến. [p95](../lambda2/p6/review.py#L22) dùng nội suy tuyến tính. Số 30,41 ms là trung vị của 5 giá trị p95. Không có đủ mẫu thô để tính p95 gộp 150 yêu cầu. Phép đo này không bao gồm thời gian vẽ trang hoặc chu kỳ cập nhật 3 giây của dashboard.

## 3. Batch, Kafka và tính nhất quán

| Lượt | M07 chạy (s) | M17 theo dõi (s) | Mẫu M17 | Mẫu khi M07 chạy | Khoảng cách mẫu lớn nhất (s) | Lag cuối |
|---|---:|---:|---:|---:|---:|---:|
| `e2e8905` | 74,9 | 739,6 | 134 | 13 | 9,672 | 0 |
| `e2e7325` | 238,7 | 980,7 | 178 | 43 | 12,498 | 0 |
| `e2e8379` | 71,8 | 555,9 | 101 | 13 | 10,688 | 0 |
| `e2e1080` | 71,5 | 546,9 | 110 | 14 | 6,020 | 0 |
| `e2e4355` | 74,3 | 582,2 | 117 | 15 | 7,020 | 0 |

M07 được đo từ `running` đến `published` trong `ticks.jsonl`. M17 đo từ mẫu đầu đến mẫu cuối. Ví dụ ở `e2e4355`, **582,2 giây là khoảng M17 giám sát**, còn 619,9 giây là thời gian toàn lượt. Hai khoảng này chồng lên nhau.

| Kiểm tra trên 5 lượt | Kết quả |
|---|---|
| M13 và G01 | 3.995.100 bản ghi qua 5 lần phát lại cùng khung thời gian. Mỗi lượt có 88 tệp Raw và ba phân vùng lần lượt nhận 272.700, 272.700, 253.620 bản ghi. |
| W1, W2 và W3 | Mỗi lượt có 180 mốc W1, 12 khung W2 và đủ 12 khung đầu vào W3. Độ phủ mô hình ghi nhận 100% trên tải mô phỏng. |
| G06 và G07 | 53.268 điểm dự báo mỗi lượt, tổng 266.340 điểm. 28 phần thông điệp Kafka cho mỗi phiên dự báo. |
| M07 và M08 | 20/20 tác vụ hoàn thành ngay lần đầu, 15/15 phép đối chiếu giờ có chênh lệch 0. |
| M17 | 640 mẫu, trong đó 98 mẫu khi Batch chạy. Kiểm tra 8 nhóm × 3 phân vùng tại từng mẫu. Tổng lag đỉnh lên đến 1.598.040 do nhiều nhóm đọc cùng dữ liệu. |
| Ngoại lệ | `e2e8905` có 2 vị trí thiếu thông tin tuổi bản ghi, đã đối chiếu lại bằng timestamp Kafka theo [quy tắc M17](../lambda2/p8/e2e/acceptance.py#L43). Bốn lượt còn lại không cần bước này. |

## 4. Điểm cần tối ưu và giới hạn

**Ưu tiên đo sâu Batch và W1.** So với `e2e4355`, lượt chậm nhất `e2e7325` mất thêm 442,8 giây. Hai khoảng từ G01 đến W1/W2 và từ G07 đến biên nhận lịch M07 chiếm 317,5 giây, khoảng 72% phần chênh lệch. Riêng thời gian M07 ở trạng thái chạy tăng từ 74,3 lên 238,7 giây. Trong khi đó, suy luận của lượt chậm nhất chỉ mất 786,4 ms. Nên thu thêm thời gian chờ Hive, I/O và CPU theo giai đoạn trước khi kết luận nguyên nhân. Các lượt khác điều kiện chạy, chưa thể quy chênh lệch cho việc chuyển ổ hoặc gỡ P0.

**Khả năng sẵn sàng của dashboard.** Sau khởi động nguội, V2 phục hồi lượt cũ `e2e1080` rồi công bố `e2e4355`. Có 3 lần đọc `/data` đầu lượt trả HTTP 503 trong 66 lần quan sát, sau đó tự phục hồi. Đây là đường đọc trạng thái riêng, khác bài đo API M11. Nên hiển thị trạng thái chờ mẫu đầu để người xem biết pipeline đang chuẩn bị dữ liệu.

**Tài nguyên.** RAM đỉnh của riêng tiến trình đọc API nằm trong khoảng 83,2–83,5 MiB theo `ru_maxrss`. Lượt `e2e4355` ghi nhận dung lượng trống tối thiểu 34,21 GiB trên C và 68,93 GiB trên D trong thời gian theo dõi. Đây là số đo ổ đĩa toàn máy. Chưa có chuỗi CPU, RAM, GPU và I/O toàn hệ thống để đánh giá tài nguyên cực đại.

## 5. Kiểm tra lại ngoại tuyến

Với bản clone Git, chạy `python -B -m unittest discover -s tests/cleanlab -p test_benchmark_v2.py` từ thư mục gốc. Hai kiểm thử đối chiếu bảng, biểu đồ, phép cộng các giai đoạn và tốc độ tính từ CSV. Bước này không cần WSL hay biên nhận riêng.

Từ gốc dự án, dùng Python và bộ biên nhận cục bộ trong `tests/runtime/lab/<mã_lượt>/`. Các tệp này được loại khỏi Git. Xem [CSV](runs.csv) nếu chỉ cần đọc hoặc tính lại các thống kê tổng hợp.

```powershell
python -B tests/cleanlab/benchmark_v2.py
```

Lệnh mặc định xác minh 5 lượt bằng [audit.py](../tests/cleanlab/audit.py#L22), so sánh ID, checkpoint, mốc thời gian, số bản ghi và kiểm tra CSV, SVG có còn khớp. Tùy chọn `--write` chỉ tạo lại `runs.csv` và `timings.svg`. Khi thay tập lượt, cần rà soát lại nội dung báo cáo.

**Các đoạn trên biểu đồ** là hiệu thời điểm các biên nhận `baseline → 03-g01 → 04-speed → 06-g07 → schedule → sealed`. Mỗi đoạn có thể chứa nhiều tác vụ và thời gian chờ. Năm đoạn cộng lại thành toàn lượt. Không cộng thêm M07, M17 hoặc suy luận vào tổng này.

**Bằng chứng bổ sung trên máy thử** nằm trong `tests/runtime/lab/cold-after-p0/` gồm `watch.jsonl` và `verified.json`. [Biên bản vận hành](../V2_CA_NHAN.md) mô tả bối cảnh các lượt và quy trình khởi động.
