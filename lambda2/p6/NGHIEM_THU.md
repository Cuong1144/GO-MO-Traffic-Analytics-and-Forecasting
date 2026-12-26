# P6 · Biên bản diễn tập 19/12/2026

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

**HOLD ngày 19/12/2026.** Tại thời điểm lập biên bản, V1 vẫn phục vụ. Bảng dưới là kết quả ban đầu. Xem [7 mục ngoài T06](NGHIEM_THU_NGOAI_T06.md) và [lượt rút gọn sau đó](NGHIEM_THU_RUT_GON.md).

## Ma trận

| Ca | Kết quả và giới hạn | Bằng chứng |
|---|---|---|
| T01 | Phát từ journal cố định, SQLite mới, lịch 45×. 180 phút trong 242,89 giây, có lúc trễ lịch 19,99 giây rồi bắt kịp. 803.459 Raw, 799.020 khóa, 180 W1, 12 W2 với 53.268 khóa và một dự báo trực tiếp 53.268 điểm. Khớp ba giờ P5 qua mã băm W2 của P3. Ba lượt M10 ngày 08/01/2022 thuộc sáu phiên Batch đối chiếu riêng. | Phát nhanh · Từng mốc · Batch · Ba giờ P5 |
| T02 | 4.439 bản lặp không tăng tổng. Kafka riêng phát 1.097 bản, có 12 lặp và một xung đột. Thử mất 1.000 cảm biến, thiếu cả phút, vùng đệm sắp hết hạn. Trường hợp mất cửa sổ và hai lần đổi mùa dùng lại phép thử P3, kiểm tra thêm các cửa sổ Madrid P4 trên đợt mới. | Kafka · Dữ liệu thiếu · Chính sách P3 · Đổi giờ |
| T03 | G02 ngắt sau giao dịch, phục hồi tới commit trong 10,95 giây. G05 ngắt ở 11/12, tiếp tục tới dự báo trong 4,73 giây. G06 và G07 khôi phục từ 26/27 phần, tổng lượt transfer 31,40 giây. G07 dừng trước Hive, đăng ký lại sau khi G06 đã công bố. Thời gian toàn lệnh gồm cả thao tác kiểm tra, không phải phép đo riêng thời điểm worker bắt đầu nhận việc. | G02 · G05 · G06 · G07 · Đọc lại |
| T04 | Dùng điểm kết nối đóng riêng để mô phỏng lỗi. Hàng đợi W1 giới hạn ba lô mỗi đích. Hai cảnh báo, gửi bù và đọc lại bốn lô mỗi đích, thử gửi lặp, tồn cuối 0. MySQL phục hồi ba lô trong 0,43 giây, HDFS trong 0,56 giây. Đối chiếu thêm bằng chứng P5 của bốn chế độ M09 và lỗi M10. | Hàng đợi · Cảnh báo · Hive và MySQL · M09 · M10 |
| T05 | Trang chủ, tham số stream, sensor, forecast_sensor, forecast_stream, forecast_id, mã sai và phiên cũ. 17 luồng, 9 phiên, M13, W3, M17. 81 yêu cầu nền qua cặp M11 và 103 yêu cầu nền qua cặp có dữ liệu mới, 0 lỗi chuyển tuyến. Yêu cầu đang xử lý giữ nguyên thế hệ. | Hợp đồng API · HTTP · Chuyển tuyến |
| T06 | **Đang đo lại trong p6c.** Chu kỳ 60 giây theo đồng hồ đơn điệu, 1.440 phút, 96 W2 và 85 lượt đủ lịch sử dự kiến. Đọc nguồn đã lưu, ghi W1 và G06 cục bộ. Không diễn giải thành phép đo 24 giờ toàn tuyến Kafka–MySQL. | Tiến độ · Từng phút · M17 và tài nguyên |
| T07 | Khớp 799.020 khóa với V1 và 53.268 điểm dự báo. Kiểm tra khóa SQLite 101 ms rồi thử lại thành công. Đã đo CPU, bộ nhớ, I/O, ba chế độ khởi động và hai mức đồng thời. **Đạt với bộ đọc thử trên luồng thí điểm.** API đối chứng 18767 vẫn chậm. | So từng điểm · Đo theo tác vụ · Tài nguyên worker · [Bản thử](T07.md) |
| T08 | Ghim ở phút 176. Chặn thiếu snapshot và lệch một partition. Giữ V2 khi V1 còn thiếu bốn phút, sau đó tiếp tục chặn vì thiếu mã dự báo. Bù xong mới trả V1. Đọc lại cả hai ID sau 2,06 giây kể từ yêu cầu quay lại. Khởi động lại bộ định tuyến thử ở thế hệ 2, từ chối checkpoint thiếu. Ca lịch lỡ kế thừa P5. | Sổ chuyển · Khởi động lại · Timer P5 |

## Điều kiện hiệu năng

Đo xen kẽ với cùng truy vấn M11, cùng luồng và cảm biến. Mỗi backend nhận 180 yêu cầu.

| Số người đọc đồng thời | Mẫu mỗi backend | P95 V1 | P99 V1 | P95 V2 |
|---|---:|---:|---:|---:|
| 1 | 60 | 7,18 ms | 8,03 ms | 24,62 ms |
| 2 | 120 | 13,34 ms | 15,96 ms | 32,27 ms |

Ở cả hai mức, P95 V2 vượt P99 V1. Đây là tiêu chí so sánh thực nghiệm của đợt này. Trong 32 lượt dựng cùng nội dung cho mỗi bộ đọc, P95 MySQL là 21,18 ms và SQLite là 2,98 ms. Đo chi tiết ghi 17 thao tác gồm kết nối và các lần gọi bộ đọc, trung bình tổng 14,05 ms mỗi yêu cầu. Chi phí phân bố trên nhiều truy vấn. Cần đánh giá lại số lượt truy vấn, chi phí kết nối và đo lại cùng tải trước khi cân nhắc P7. Chưa sửa kho phục vụ gốc.

Lượt đầu dừng có chủ đích sau 17 phút dữ liệu. Trong 542 mẫu có hai lỗi M17 ngay sau khoảng trống 274,30 giây. Dịch vụ sau đó phản hồi trở lại. Không đủ bằng chứng kết luận về tính liên tục trong khoảng này. Mốc W2 đầu tiên khớp phát nhanh. Bản ghi 1× ban đầu được giữ riêng.

M17 còn ghi nhận G05 và G08 của a4 mỗi nhóm tồn 48 bản ghi cùng một topic. Đọc kiểm tra cho thấy hai luồng P2, mỗi luồng 24 bản ghi, tuổi bản cũ nhất khoảng 15,66 giờ trên thời hạn 72 giờ. Đọc bù hoàn tất trong 8,49 giây. Cả hai nhóm có vị trí tiếp theo lần lượt là 30, 70, 20, lag 0. Không đặt lại offset và không phát dự báo mới cho các luồng P2.
