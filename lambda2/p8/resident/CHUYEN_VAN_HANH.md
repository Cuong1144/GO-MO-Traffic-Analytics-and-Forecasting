# Lambda 2.0 · Phương án chuyển vận hành ngày 21/12/2026

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../../V2_CA_NHAN.md).

**Quyết định hiện tại là HOLD.** V1 giữ quyền công bố. GO-MO-P0 là môi trường thử. Không khởi động GO-MO đồng thời trên cùng máy do dùng chung cổng hạ tầng. Chưa có số đo tải đồng thời của hệ thống chính. Biên nhận tổng hợp ghi phiên, tệp lệch và đường dẫn phục hồi.

## Điều kiện trước mốc T

1. Chủ vận hành ghi vào biên bản mã bản dựng, người trực, luồng, chức năng, giờ sự kiện T, phiên bản lược đồ và danh sách mọi ứng dụng đọc, lịch, writer, tài khoản dịch vụ. Giữ người chịu trách nhiệm cho từng quyết định chuyển và quay lui. Chưa xác định đủ người đọc thì giữ V1.
2. Dựng V2 ở máy hoặc mạng tách biệt. Dùng tài khoản tối thiểu, đường dẫn HDFS, database, topic thử và nhóm đọc riêng. Không chuyển lối tắt Startup của laptop, quyền root hoặc broker tạm sang sản xuất. Đo nguồn thực một phút, thử cả thiếu, trùng, đến muộn, gián đoạn và khởi động lại có hàng đợi. Đối chiếu cùng mốc dữ liệu, phiên Sensors, checkpoint và ID dự báo.
3. Chụp đồng thời M17 của hai bên. Thu thập 21 vị trí V1 và 24 vị trí V2, tuổi bản tin, byte, tốc độ, độ trễ HTTP, tài nguyên, cửa sổ mở và hàng đợi. Kiểm tra lại hạn lưu sau thời gian ngừng, khởi động và bù tải. Không dùng mẫu của hai đợt khác nhau.
4. Kiểm thử phục hồi trên máy tách biệt từ bản sao mới. Xác nhận V1 đọc được, có khả năng theo kịp trong khi V2 thử tải. Chỉ chuyển khi có phê duyệt phạm vi thật và đủ bằng chứng.

## Trình tự tại T

| Lần | Chuyển từng chức năng | Đối chiếu trước bước sau |
|---|---|---|
| 1 | W1 cho nhóm đọc thử | Phiên, revision, sensor, cửa sổ và checksum |
| 2 | G06 | ID công bố, 12 mốc, tổng điểm, khóa và phản hồi Dashboard |
| 3 | G07 | Mã G06, ORC, partition Hive, marker và khả năng đọc ID cũ |
| 4 | Batch-M08 | Đối chiếu từng giờ đủ dữ liệu, độ phủ và chênh lệch bằng 0 |
| 5 | M03 | Ghim danh mục Sensors cho từng cửa sổ, đối chiếu hash |
| 6 | G01 | Chốt offset kế tiếp, xác nhận Raw đã bền vững, chỉ một chủ ghi |
| 7 | M07 | Kiểm tra lịch, chạy bù, khóa chống trùng và M17 của G01–G08 |

Mỗi lần chỉ đổi một tham chiếu có kiểm tra thế hệ cũ. Chặn writer cũ trong phạm vi đã bàn giao trước khi mở writer mới. Dữ liệu trước T thuộc V1, từ T thuộc V2, kể cả hiệu chỉnh đến muộn. Đối chiếu sau từng bước rồi mới tăng lưu lượng.

## Dừng và quay lui

Khi mất offset, trùng khóa, sai phiên, thiếu kết quả, lùi mốc, lỗi HTTP do đổi tuyến, thiếu vùng đệm hoặc M17 mất mẫu, dừng mở rộng và chặn công bố V2 ở phần lỗi. Lưu offset và ảnh trạng thái. Quay lui các bước đã chuyển theo thứ tự ngược từ M07 tới W1. Xác nhận V1 đã theo kịp, chuyển tham chiếu bằng thế hệ mới, đối chiếu từ điểm khớp cuối cùng rồi kiểm tra API và lịch. Nếu V1 chưa an toàn, giữ bản đã xác minh có cảnh báo cũ. Không đặt lại offset hoặc phát lại mù.

Theo dõi ít nhất 7 ngày sau chuyển thật, gồm qua ngày và tải cao. Chỉ xem xét ngừng từng công cụ sau khi không còn phụ thuộc, có bằng chứng phục hồi và quyết định riêng. Giữ Oozie đến cuối.

Tại gốc dự án chạy `python -B -m lambda2.p8.resident.handover`. Lệnh kiểm tra hồ sơ đã lưu. Để kiểm tra thêm mẫu mới, truyền `--sample <tệp-JSON>`. Mẫu có at theo Unix giây, pending, pause_s, restart_s, reserve_s, monitors và rates. Mỗi mục monitors 8767 và 18767 có stale, alerts và positions dạng [nhóm, partition, next, end, lag]. Mỗi hàng rates dùng group dạng 8767/G01 hoặc 18767/G01, partition, begin, next, end, arrival_rps, service_rps, oldest_age_s, ttl_s, retained_bytes, limit_bytes, write_Bps. Xem [bài thử dữ liệu giả](test_handover.py). Lệnh từ chối mẫu cũ, lệch offset, thiếu vị trí, tốc độ xử lý không vượt tốc độ đến hoặc thiếu thời gian an toàn. Kết quả không tự cấp quyền chuyển.
