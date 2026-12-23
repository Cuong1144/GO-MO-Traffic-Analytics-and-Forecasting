# Lambda 2.0 · Phương án chuyển vận hành ngày 21/12/2026

**Cập nhật sau kiểm tra V1.** [Đối chiếu ảnh đĩa](../../../tests/p8_disk_audit/README.md) đã xác minh 42 khối thay đổi và chưa phát hiện sai lệch trong 5 kho SQLite hoặc 21 vị trí Kafka. Giữ bằng chứng và mốc P0 cũ. Trước chuyển cần xử lý riêng thay đổi danh tính ảnh đĩa, không tự động thay ngưỡng kiểm tra hoặc khôi phục đè.

**Cập nhật 01h56.** [Bản kiểm tra mới](../../../tests/runtime/lambda2_a18/short-acceptance/1797792985561551600.json) có 7/8 nhóm đạt. P6_other dừng vì ổ đĩa gốc khác mốc P0. Các kết quả tám nhóm và gói 524 tệp phía dưới thuộc lần rà soát trước. Gói hiện tại có [hướng dẫn và giới hạn riêng](GOI_DOC_LAP.md). Trước khi chuyển, cần xác định nguyên nhân, đối chiếu dữ liệu nghiệp vụ trên bản sao mới của đĩa hiện tại với P0 và nghiệm thu lại các phần bị ảnh hưởng. Không thay đổi mốc P0 để bỏ qua cảnh báo.

**Quyết định hiện tại là HOLD.** V1 giữ quyền công bố. GO-MO-P0 là môi trường thử. Không khởi động GO-MO đồng thời trên cùng máy do dùng chung cổng hạ tầng. Chưa có số đo tải đồng thời của hệ thống chính. [Biên nhận tổng hợp](../../../tests/runtime/lambda2_a18/p8-handover.json) ghi phiên, tệp lệch và đường dẫn phục hồi.

## Phạm vi đã kiểm chứng

| Giai đoạn | Bằng chứng và giới hạn |
|---|---|
| P0–P1 | Đối chiếu mã băm ảnh đĩa lúc phục hồi, 21 vị trí khi dừng, trạng thái ready và nhật ký 8 ca trước đây. Chưa tạo ảnh mới của hệ thống chính. |
| P2–P5 | Bốn biên nhận 06-audit đạt. Đã nạp bản phục hồi vào MySQL tạm, đối chiếu từng hàng và mã băm của 14 bảng. |
| P6 | Tính lại tám nhóm laptop từ nhật ký cuối, gồm T06-A/B/C và HTTP. Bản chụp T06-B 59 mẫu là kết quả giữa chừng. |
| P7 | Bảy bước chuyển và bảy bước quay lui từ p7x là diễn tập. Kiểm tra bổ sung trên cổng 28886 đã xác nhận 8 tổ hợp SQLite/MySQL và API. |
| P8 | Dữ liệu lịch sử 15 phút, HDFS/Hive, Chrome, chuyển đường đọc, khởi động sau đăng nhập và khôi phục hàng đợi. Chưa có nguồn trực tiếp một phút trong bài lịch sử. |

Trong 154 ca chạy lại, 153 đạt. Ca test_frozen_readers dừng ở điều kiện cần gomo-stack-m11 trên 8767. Bài thay thế trên bản phục hồi kiểm tra tám tổ hợp bằng cả serve.render và Snapshot. Cần chạy lại ca gốc trên môi trường có M11 đúng cấu hình. Không bật dịch vụ cũ chỉ để vượt kiểm tra.

## Gói ứng viên và phục hồi

- [Gói bản sao](../../../tests/runtime/lambda2_a18/p8-clone-1797792069501745006.tar.gz) chứa 524 tệp ứng dụng và 5 tệp systemd. Bản kê [p8-stage.json](../../../tests/runtime/lambda2_a18/p8-stage.json) liệt kê từng SHA-256. Gói dùng đường dẫn riêng của GO-MO-P0 và phụ thuộc Linux, Java, Python, Hive, Hadoop, Kafka, MySQL cùng dữ liệu đã nạp. Không triển khai nguyên gói lên GO-MO.
- Hai tệp khác phiên đang chạy là bus.py có thêm nhánh lịch sử và install.py đã sửa bật dịch vụ feed. Các tệp vắng chủ yếu phục vụ thử nghiệm và nâng cấp. Bản đang chạy đã bật feed. Trước khi chuyển phải xác nhận lại đúng bản dựng, tách kiểm thử khỏi gói chạy chính, kiểm kê phần M00–M17 lấy từ bản đóng băng và thử cài sạch trên máy đích cách ly.
- Vị trí phục hồi trên GO-MO-P0 là `/var/lib/gomo-p8/restore-1797791763525036424`. Nén queue.db và speed.sqlite từ SQLite Backup API, giữ manifest cùng các biên nhận công bố. Đã giải nén riêng, so SHA-256, integrity_check, hàng đợi và HTTP với e2e9636. Bản này cùng ổ đĩa, chỉ đủ kiểm chứng phục vụ và hàng đợi. Phải sao lưu độc lập Raw, checkpoint, offset, dữ liệu HDFS, Metastore, cấu hình, quyền và hàng đợi trước chuyển thật. Không ghi đè kho đang mở.
- D còn khoảng 19 GiB khi rà soát, ngưỡng để worker bắt đầu là 18 GiB. Cần dự trù riêng dung lượng tăng trưởng của cả đợt, ghi lại và rollback. Không tự xóa Raw hay bằng chứng cũ.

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

## Kiểm tra lại chỉ đọc

Tại gốc dự án chạy `python -B -m lambda2.p8.resident.handover`. Lệnh kiểm tra hồ sơ đã lưu. Để kiểm tra thêm mẫu mới, truyền `--sample <tệp-JSON>`. Mẫu có at theo Unix giây, pending, pause_s, restart_s, reserve_s, monitors và rates. Mỗi mục monitors 8767 và 18767 có stale, alerts và positions dạng [nhóm, partition, next, end, lag]. Mỗi hàng rates dùng group dạng 8767/G01 hoặc 18767/G01, partition, begin, next, end, arrival_rps, service_rps, oldest_age_s, ttl_s, retained_bytes, limit_bytes, write_Bps. Xem [bài thử dữ liệu giả](test_handover.py). Lệnh từ chối mẫu cũ, lệch offset, thiếu vị trí, tốc độ xử lý không vượt tốc độ đến hoặc thiếu thời gian an toàn. Kết quả không tự cấp quyền chuyển.
