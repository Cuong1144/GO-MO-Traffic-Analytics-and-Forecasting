# P6 · Biên bản diễn tập 19/12/2026

**Cập nhật p6d và p6di** — [Bảy hạng mục ngoài T06 đã đạt trên bản sao](NGHIEM_THU_NGOAI_T06.md). Đã đo riêng thời gian phục hồi, diễn tập bộ đọc tối ưu qua năm phiên MySQL và xác minh quay lại. Ma trận bên dưới lưu kết quả các lượt trước. T06 có khoảng trống giám sát khi máy vào chế độ chờ. Quyền phục vụ vẫn ở V1.

**HOLD · Giữ V1, chưa chuyển P7.** [Cập nhật T06 và T07](T07.md) · [Cách vận hành và đọc kết quả](README.md) · [Kế hoạch](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md) · [Kết quả lượt đầu](../../tests/runtime/lambda2_a18/p6/07-audit.json) · [Kiểm toán tạm p6c](../../tests/runtime/lambda2_a18/p6c/interim.json).

Hai điều kiện còn mở là đủ thời gian 1× và độ trễ HTTP V2 trên 18767. Bộ đọc thử ở 28770 đã đạt cả bốn kiểu tải trong hai lượt đo. Xem [kết quả chi tiết và chi phí khởi động](T07.md). Ma trận bên dưới ghi kết quả ban đầu và trạng thái lượt thử mới.

## Ma trận

| Ca | Kết quả và giới hạn | Bằng chứng |
|---|---|---|
| T01 | Phát từ journal cố định, SQLite mới, lịch 45×. 180 phút trong 242,89 giây, có lúc trễ lịch 19,99 giây rồi bắt kịp. 803.459 Raw, 799.020 khóa, 180 W1, 12 W2 với 53.268 khóa và một dự báo trực tiếp 53.268 điểm. Khớp ba giờ P5 qua mã băm W2 của P3. Ba lượt M10 ngày 08/01/2022 thuộc sáu phiên Batch đối chiếu riêng. | [Phát nhanh](../../tests/runtime/lambda2_a18/p6/fast.json) · [Từng mốc](../../tests/runtime/lambda2_a18/p6/fast.jsonl) · [Batch](../../tests/runtime/lambda2_a18/p4_p6/05-batch.json) · [Ba giờ P5](../../tests/runtime/lambda2_a18/p5/03-reconcile.json) |
| T02 | 4.439 bản lặp không tăng tổng. Kafka riêng phát 1.097 bản, có 12 lặp và một xung đột. Thử mất 1.000 cảm biến, thiếu cả phút, vùng đệm sắp hết hạn. Trường hợp mất cửa sổ và hai lần đổi mùa dùng lại phép thử P3, kiểm tra thêm các cửa sổ Madrid P4 trên đợt mới. | [Kafka](../../tests/runtime/lambda2_a18/p3_p6/01-transport.json) · [Dữ liệu thiếu](../../tests/runtime/lambda2_a18/p6/03-faults.json) · [Chính sách P3](../../tests/runtime/lambda2_a18/p3/05-policy.json) · [Đổi giờ](../../tests/runtime/lambda2_a18/p4_p6/02-clock.json) |
| T03 | G02 ngắt sau giao dịch, phục hồi tới commit trong 10,95 giây. G05 ngắt ở 11/12, tiếp tục tới dự báo trong 4,73 giây. G06 và G07 khôi phục từ 26/27 phần, tổng lượt transfer 31,40 giây. G07 dừng trước Hive, đăng ký lại sau khi G06 đã công bố. Thời gian toàn lệnh gồm cả thao tác kiểm tra, không phải phép đo riêng thời điểm worker bắt đầu nhận việc. | [G02](../../tests/runtime/lambda2_a18/p3_p6/crash.json) · [G05](../../tests/runtime/lambda2_a18/p4_p6/01-resume.json) · [G06](../../tests/runtime/lambda2_a18/p4_p6/partial-G06.json) · [G07](../../tests/runtime/lambda2_a18/p4_p6/partial-G07.json) · [Đọc lại](../../tests/runtime/lambda2_a18/p4_p6/04-readback.json) |
| T04 | Dùng điểm kết nối đóng riêng để mô phỏng lỗi. Hàng đợi W1 giới hạn ba lô mỗi đích. Hai cảnh báo, gửi bù và đọc lại bốn lô mỗi đích, thử gửi lặp, tồn cuối 0. MySQL phục hồi ba lô trong 0,43 giây, HDFS trong 0,56 giây. Đối chiếu thêm bằng chứng P5 của bốn chế độ M09 và lỗi M10. | [Hàng đợi](../../tests/runtime/lambda2_a18/p6/03-faults.json) · [Cảnh báo](../../tests/runtime/lambda2_a18/p6/alerts.jsonl) · [Hive và MySQL](../../tests/runtime/lambda2_a18/p4_p6/04-sinks.json) · [M09](../../tests/runtime/lambda2_a18/p5/05-recovery.json) · [M10](../../tests/runtime/lambda2_a18/p5/06-jobs.json) |
| T05 | Trang chủ, tham số stream, sensor, forecast_sensor, forecast_stream, forecast_id, mã sai và phiên cũ. 17 luồng, 9 phiên, M13, W3, M17. 81 yêu cầu nền qua cặp M11 và 103 yêu cầu nền qua cặp có dữ liệu mới, 0 lỗi chuyển tuyến. Yêu cầu đang xử lý giữ nguyên thế hệ. | [Hợp đồng API](../../tests/runtime/lambda2_a18/p6/01-api.json) · [HTTP](../../tests/runtime/lambda2_a18/p6/http.jsonl) · [Chuyển tuyến](../../tests/runtime/lambda2_a18/p6/02-routing.json) |
| T06 | **Đang đo lại trong p6c.** Chu kỳ 60 giây theo đồng hồ đơn điệu, 1.440 phút, 96 W2 và 85 lượt đủ lịch sử dự kiến. Đọc nguồn đã lưu, ghi W1 và G06 cục bộ. Không diễn giải thành phép đo 24 giờ toàn tuyến Kafka–MySQL. | [Tiến độ](../../tests/runtime/lambda2_a18/p6c/progress.json) · [Từng phút](../../tests/runtime/lambda2_a18/p6c/live.jsonl) · [M17 và tài nguyên](../../tests/runtime/lambda2_a18/p6c/resources.jsonl) |
| T07 | Khớp 799.020 khóa với V1 và 53.268 điểm dự báo. Kiểm tra khóa SQLite 101 ms rồi thử lại thành công. Đã đo CPU, bộ nhớ, I/O, ba chế độ khởi động và hai mức đồng thời. **Đạt với bộ đọc thử trên luồng thí điểm.** API đối chứng 18767 vẫn chậm. | [So từng điểm](../../tests/runtime/lambda2_a18/p6/points.json) · [Đo theo tác vụ](../../tests/runtime/lambda2_a18/p6/04-bench.json) · [Tài nguyên worker](../../tests/runtime/lambda2_a18/p6/workers.tsv) · [Bản thử](T07.md) |
| T08 | Ghim ở phút 176. Chặn thiếu snapshot và lệch một partition. Giữ V2 khi V1 còn thiếu bốn phút, sau đó tiếp tục chặn vì thiếu mã dự báo. Bù xong mới trả V1. Đọc lại cả hai ID sau 2,06 giây kể từ yêu cầu quay lại. Khởi động lại bộ định tuyến thử ở thế hệ 2, từ chối checkpoint thiếu. Ca lịch lỡ kế thừa P5. | [Sổ chuyển](../../tests/runtime/lambda2_a18/p6/routing.jsonl) · [Khởi động lại](../../tests/runtime/lambda2_a18/p6/06-restart.json) · [Timer P5](../../tests/runtime/lambda2_a18/p5/06-scan.json) |

## Điều kiện hiệu năng

[Đo xen kẽ](../../tests/runtime/lambda2_a18/p6/05-profile.json) với cùng truy vấn M11, cùng luồng và cảm biến. Mỗi backend nhận 180 yêu cầu.

| Số người đọc đồng thời | Mẫu mỗi backend | P95 V1 | P99 V1 | P95 V2 |
|---|---:|---:|---:|---:|
| 1 | 60 | 7,18 ms | 8,03 ms | 24,62 ms |
| 2 | 120 | 13,34 ms | 15,96 ms | 32,27 ms |

Ở cả hai mức, P95 V2 vượt P99 V1. Đây là tiêu chí so sánh thực nghiệm của đợt này. Trong 32 lượt dựng cùng nội dung cho mỗi bộ đọc, P95 MySQL là 21,18 ms và SQLite là 2,98 ms. [Đo chi tiết](../../tests/runtime/lambda2_a18/p6/05-queries.json) ghi 17 thao tác gồm kết nối và các lần gọi bộ đọc, trung bình tổng 14,05 ms mỗi yêu cầu. Chi phí phân bố trên nhiều truy vấn. Cần đánh giá lại số lượt truy vấn, chi phí kết nối và đo lại cùng tải trước khi cân nhắc P7. Chưa sửa kho phục vụ gốc.

## Bảo toàn và theo dõi

[57 kiểm thử V1](../../tests/runtime/lambda2_a18/p6/regression.log), [8 kiểm thử P0–P1](../../tests/runtime/lambda2_a18/p6/regression-windows.log) và [5 kiểm thử quyết định P6](../../tests/runtime/lambda2_a18/p6/checks.log) đạt. Năm phép kiểm logic sử dụng mẫu trong bộ nhớ và không được tính vào T06.

GO-MO gốc tắt trước khi mở bản sao. [Trước](../../tests/runtime/lambda2_a18/p6/before-original.json) và [giữa đợt](../../tests/runtime/lambda2_a18/p6/interim-original.json) khớp SHA-256 của 248 tệp, kích thước và thời điểm sửa VHDX. Không băm lại toàn bộ ổ. [Các mẫu giám sát](../../tests/runtime/lambda2_a18/p6/watch.jsonl) chỉ phản ánh khoảng đã quan sát trong bản sao. Cổng 8767 vẫn do M11 V1 của bản sao giữ. V2 không có quyền phục vụ chính thức.

### Khoảng trống quan sát và đọc bù

Lượt đầu dừng có chủ đích sau 17 phút dữ liệu. Trong 542 mẫu có hai lỗi M17 ngay sau khoảng trống 274,30 giây. Dịch vụ sau đó phản hồi trở lại. Không đủ bằng chứng kết luận về tính liên tục trong khoảng này. Mốc W2 đầu tiên khớp phát nhanh. [Bản ghi 1× ban đầu](../../tests/runtime/lambda2_a18/p6/live.jsonl) được giữ riêng.

M17 còn ghi nhận G05 và G08 của a4 mỗi nhóm tồn 48 bản ghi cùng một topic. [Đọc kiểm tra](../../tests/runtime/lambda2_a18/p6/catchup-pre.json) cho thấy hai luồng P2, mỗi luồng 24 bản ghi, tuổi bản cũ nhất khoảng 15,66 giờ trên thời hạn 72 giờ. [Đọc bù](../../tests/runtime/lambda2_a18/p6/catchup-post.json) hoàn tất trong 8,49 giây. Cả hai nhóm có vị trí tiếp theo lần lượt là 30, 70, 20, lag 0. Không đặt lại offset và không phát dự báo mới cho các luồng P2.

Đợt p6b bắt đầu lại từ phút đầu với cùng PID dịch vụ V1, đủ 24 vị trí V2 không còn tồn. [Nhật ký p6b](../../tests/runtime/lambda2_a18/p6b/watch.jsonl) dừng sau 15 phút khi WSL tắt. Đợt p6c dùng kho mới. Khi monitor kết thúc, kết luận nằm ở `tests/runtime/lambda2_a18/p6c/07-audit.json`. Nếu thiếu tệp này, còn cảnh báo, thiếu thời lượng hoặc vượt ngưỡng so sánh, tiếp tục giữ V1.
