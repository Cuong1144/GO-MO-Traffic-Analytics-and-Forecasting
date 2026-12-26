# P8 · Các bước thử và phục hồi

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

Mỗi lượt chỉ thay đổi một yếu tố. Ghi cấu hình, dữ liệu đầu vào, chỉ số trước và sau, cùng điều kiện quay lui. [Kết quả thử tải](NGHIEM_THU_RUT_GON.md).

| Thứ tự | Thay đổi đề xuất trên bản sao riêng | Đo và kiểm tra | Khi phải quay lại |
|---|---|---|---|
| 1 · M13 | Thử giới hạn lô nhỏ ở producer riêng, ví dụ 32 rồi 64 bản tin. Giữ key sensor, idempotence, acks và nhịp xác nhận. [Nguồn sensor](../../M13/producer.py#L74) đang flush từng bản vì stdin có thể chờ vô hạn, cần đo riêng với phát lại tệp | Số bản gửi và xác nhận, độ trễ đến ack, preview, thứ tự theo key, số bản Raw, CPU và throughput. Không suy lợi ích trên sensor từ thử CSV | Dừng cấp lô mới, chờ callback, giữ bản chưa xác nhận và khôi phục cấu hình producer gốc |
| 2 · Nén | Ghim cỡ lô đã chọn rồi so từng codec, ví dụ none với LZ4. Chỉ đổi producer thử và kiểm tra cả reader | Byte vào và ra theo partition, CPU, P95 đến W1, checksum sau giải nén, thời gian đọc bù. Đo lại giới hạn byte | Trở lại codec đã xác minh và kiểm tra vẫn đọc được dữ liệu của cả hai codec |
| 3 · ORC | Đếm tệp nhỏ trước. [P5](../p5/clean.py#L52) đã ghi một tệp mỗi giờ. Bỏ qua gộp nếu mỗi partition chỉ có một tệp. Nếu cần, thử trong thư mục mới cùng giờ và phiên bản, giữ Snappy | Đối chiếu schema, tập khóa, null, tổng, số tệp, byte, thời gian Hive, M08 và lịch sử M10. Tạo manifest mới, giữ nguyên marker cũ | Trỏ lại vị trí và manifest trước, cô lập phiên chưa đủ |
| 4 · CPU và RAM | Hai lượt riêng đổi CPUQuota rồi MemoryMax của worker thử. Không đổi tài nguyên toàn WSL | Ba chế độ xem, trực tiếp và Batch. Đo sẵn sàng, peak RSS, CPU, I/O, thời gian chờ khóa DB từ DB, OOM và lag. Phân biệt chờ khóa API với chờ DB | Khôi phục giới hạn đầu lượt, mở từ checkpoint và so trạng thái trước khi nhận việc |
| 5 · Vòng đời | Chỉ mô phỏng số lượng theo `expiry`. Giữ lịch sử, phiên đang mở, bản chưa xác minh, hàng đợi, bản dự phòng và thông tin chống trùng | Thử lại bản tin trùng, đến muộn, mất xác nhận, khác nội dung cùng khóa. Kiểm tra phiên cũ vẫn đọc được | Hủy chính sách thử. Không xóa thật |
| 6 · Worker | Chưa tăng G02–G04. Cần chuyển trạng thái từng partition, thu hồi an toàn và sửa [kiểm tra một worker](../../M00/stack.py#L108). G05 tiếp tục giữ nguyên trục toàn mạng | Khi đủ điều kiện, thử rebalance giữa giao dịch và commit trên luồng riêng. So watermark, cửa sổ, offset, bộ chống trùng, kết quả từng khóa và thời gian bắt kịp | Đưa quyền về một worker đã khôi phục đúng trạng thái, không đặt lại offset toàn nhóm |

## Điều kiện thay thế từng dịch vụ V1

| Thành phần | Bằng chứng cần bổ sung ngoài diễn tập | Phục hồi nếu kiểm tra thất bại |
|---|---|---|
| Flume | G08 đủ luồng, độ phủ, Raw, snapshot, xử lý muộn và downtime. Kiểm tra spool M02, tùy chọn G01 và người đọc CSV lịch sử | Giữ journal và spool, mở lại G01 → M02 ở vùng V1, xác minh offset và manifest từng giờ |
| Sqoop | M03 có snapshot hiệu lực, metadata, capability, ánh xạ ID cũ, truy vấn M07 và lịch làm mới đã chuyển | Ghim snapshot cũ, kiểm kê staging, đối chiếu số khóa và checksum trước khi kích hoạt import cũ |
| Pig | Hive đủ sáu bảng, đầu ra theo giờ và ngày, cả dữ liệu thiếu, trùng và ranh giới đổi giờ. M08 và các công cụ đối chiếu còn đọc được bản lưu | Dùng báo cáo V1 đã kiểm tra, giữ output Hive khác biệt ở vùng riêng, chạy bù trên input đã ghim |
| Oozie sau cùng | M07 chứng minh chạy bù, khóa một chủ, retry và khôi phục marker. Kiểm kê coordinator, workflow con, timer, cron, tác vụ Windows, demo, M00, M08 và M10. Xác nhận các probe mới hoạt động khi không còn Oozie | Chặn cấp mới cho M07 V2, đợi việc dở, so sổ giờ đã xong và chưa xong. Chỉ bật coordinator cũ ở vùng V1 cho phần chưa bàn giao |

## Kiểm tra phục hồi và ký kết quả

1. Mỗi lần chỉ ngừng cấp việc mới cho một chức năng của một luồng đã duyệt, chờ các lô dở và lập bản sao. Đối chiếu ID, checksum, offset, marker, thế hệ và chủ công bố trước, tại và sau mốc chuyển.
2. Nếu cần quay lui đủ bảy bước, theo thứ tự M07 → G01 → M03 → Batch/M08 → G07 → G06 → W1. Chỉ chuyển tham chiếu khi dự phòng đã bắt kịp. Giữ nguyên các ID đã công bố. Với sửa đổi chỉ V2 biểu diễn được, khóa riêng đường đó, giữ bản đã xác minh và xử lý trên V2.
3. Mở lại từ snapshot đã thử khôi phục. Kiểm tra M11 qua HTTP, M17, đọc lại phiên cũ, lịch bù, nguồn đối chiếu, các vị trí Kafka và bằng chứng không ghi trùng. Không sao chép offset giữa topic hay chạy với DB trống.
4. Lưu người phụ trách, giờ UTC, luồng, phiên mã, một thay đổi, tải, chênh lệch từng chỉ số, lỗi, thời gian phục hồi và quyết định cho từng lượt. Mỗi sai lệch cần người xử lý, hạn và ca thử lại. Chỉ xem xét gỡ khi không còn phụ thuộc ẩn và đã thử khôi phục. Việc hủy kho hoặc xóa vật lý cần quyết định riêng.
