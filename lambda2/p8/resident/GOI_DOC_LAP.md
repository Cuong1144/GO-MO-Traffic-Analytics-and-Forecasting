# Lambda 2.0 · Gói phục hồi ngoại tuyến GO-MO-P0

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../../V2_CA_NHAN.md).

Gói phục hồi ngoại tuyến đã qua thử nghiệm riêng. Đây là gói dành cho bản sao P0. [Quyết định chuyển vận hành](CHUYEN_VAN_HANH.md).

- Kiểm tra cách ly khôi phục phiên e2e9636, worker và feed hoạt động, API cùng Dashboard trả kết quả. Bài thử riêng quét tệp hai lần rồi nạp 8.878 bản ghi mô phỏng vào ba phân vùng Kafka tạm. Kiểm tra lại API sau khi nạp. Dữ liệu thử chưa đi qua toàn bộ chuỗi dự báo. 71 kiểm thử đạt.
- Kiểm kê xác minh 248 tệp đóng băng. Ghi nhận 28 tên gói và module được nạp trong quá trình khởi động và phục vụ. M00 cùng M02, M03, M05, M08, M09, M11–M14 và M17 vẫn cung cấp mã dùng chung. Không còn cần cây mã gốc trên ổ D để đọc bản phục hồi. Không kết luận đã loại toàn bộ V1.
- Flume có 4 điểm tham chiếu đã phân loại, Sqoop 5, Pig 4, Oozie 7. Giữ cả bốn cho đến khi xác minh các luồng cũ. Oozie còn active trên bản sao. Không thấy tác vụ Windows hay dịch vụ Windows khớp bộ lọc tại thời điểm đo. Đây là ảnh chụp cục bộ, chưa xác minh người đọc bên ngoài. M11 cũ và API P2 không chạy khi kiểm tra. Gói mới vẫn yêu cầu tệp cấu hình P2 khi API cũ hoạt động.

## Điều kiện máy đích

- WSL2 có systemd, tài khoản gomo và mysql, cùng bố cục Linux như GO-MO-P0. Cần Python 3.10, môi trường /opt/gomo/recovery/current, Kafka và kafka-python dưới /opt/gomo, Java 17, mysqld, thư viện Arrow và tzdata đã cài trong /var/lib/gomo/m10-test-deps. Không tải thêm gói khi khởi chạy.
- Để xử lý đợt mới cần Hadoop, HDFS, Hive, Metastore, Kafka, quyền tương ứng và ổ /mnt/d. Cổng 28880–28882 dành cho đọc, 28879 và 39092–39093 dành cho đợt xử lý. Bản đóng gói chưa thay thế phần cài đặt hạ tầng này.
- Trước cài cần ít nhất 27 GiB trống cả bên Linux và ổ D. Không để sẵn /opt/gomo-p8, /var/lib/gomo-p8, /var/lib/gomo/v2/e2e9636 hoặc đơn vị gomo-p8-* trên máy đích. Trình cài từ chối ghi đè.
- Dữ liệu mồi có phiên e2e9636, hàng đợi đã hoàn tất và kho phục vụ 180 phút. Bản này không sao lưu toàn bộ Raw, Hive, trạng thái nhóm Kafka hay lịch sử V1.

[Giải nén và kiểm tra](unpack.py) · [Đối chiếu ảnh đĩa](../../../tests/p8_disk_audit/README.md)

Bài thử dùng hệ thống tệp tạm, mạng chỉ có loopback, che ổ D và đường dẫn dữ liệu hiện tại. Chạy trực tiếp worker, feed và máy chủ đọc trong vùng riêng, không đăng ký các đơn vị systemd lên máy đang hoạt động. Đây là bài kiểm tra phục hồi và tiếp nhận rút gọn. Chưa kiểm tra kích hoạt systemd trên máy sạch, chuyển quyền ghi hoặc chạy đủ ba giờ dữ liệu mới với hạ tầng tách biệt.
