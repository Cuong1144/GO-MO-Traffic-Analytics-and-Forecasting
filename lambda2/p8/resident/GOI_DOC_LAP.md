# Lambda 2.0 · Gói phục hồi ngoại tuyến GO-MO-P0

## Kết quả trên bản sao

**Gói đạt kiểm tra riêng. Chuyển chính thức vẫn HOLD.** [Tải gói ZIP nội bộ](../../../tests/runtime/lambda2_a18/Lambda-2.0-GO-MO-P0-20261221.zip) gồm 9 tệp. SHA-256 của ZIP là `1439cd36ba219127d8757cfed8b4be1911ded8e2d34c38b4d7a63ed419e34fa0`. Gói tar chứa 535 tệp ứng dụng, 5 đơn vị systemd và dữ liệu mồi. Giải nén ZIP trước khi dùng. Bản hướng dẫn trong ZIP tập trung vào thao tác cài đặt.

- [Kiểm tra cách ly](../../../tests/runtime/lambda2_a18/p8-isolated.log) khôi phục phiên e2e9636, worker và feed hoạt động, API cùng Dashboard trả kết quả. Bài thử riêng quét tệp hai lần rồi nạp 8.878 bản ghi mô phỏng vào ba phân vùng Kafka tạm. Kiểm tra lại API sau khi nạp. Dữ liệu thử chưa đi qua toàn bộ chuỗi dự báo. [71 kiểm thử](../../../tests/runtime/lambda2_a18/p8-offline-tests.log) đạt.
- [Kiểm kê](../../../tests/runtime/lambda2_a18/p8-dependency-review.json) xác minh 248 tệp đóng băng. Ghi nhận 28 tên gói và module được nạp trong quá trình khởi động và phục vụ. M00 cùng M02, M03, M05, M08, M09, M11–M14 và M17 vẫn cung cấp mã dùng chung. Không còn cần cây mã gốc trên ổ D để đọc bản phục hồi. Không kết luận đã loại toàn bộ V1.
- Flume có 4 điểm tham chiếu đã phân loại, Sqoop 5, Pig 4, Oozie 7. Giữ cả bốn cho đến khi xác minh các luồng cũ. Oozie còn active trên bản sao. Không thấy tác vụ Windows hay dịch vụ Windows khớp bộ lọc tại thời điểm đo. Đây là ảnh chụp cục bộ, chưa xác minh người đọc bên ngoài. M11 cũ và API P2 không chạy khi kiểm tra. Gói mới vẫn yêu cầu tệp cấu hình P2 khi API cũ hoạt động.
- [Nén NTFS](../../../tests/runtime/lambda2_a18/p8-compression.log) giảm 5 bản SQLite P0 từ 1.324.490.752 xuống 526.405.632 byte vật lý. Kiểm tra lại toàn bộ SHA-256 với biên nhận P0. Dọn hai bản tạm của gói thử đầu. D còn khoảng 33,25 GiB. Gói ứng viên dự trù 4 GiB mỗi lần dựa trên hai phiên khoảng 2,9 GiB. Ngưỡng bắt đầu mới là 26 GiB, thử lại 22 GiB. Đây là ước tính, không giữ chỗ vật lý. Dịch vụ cũ vẫn áp dụng ngưỡng 18 GiB.

## Chênh lệch cần điều tra

[Nhật ký VHDMP](../../../tests/runtime/lambda2_a18/p8-original-vhd-events.json) ghi nhận đĩa M00 được đưa trực tuyến lúc 01h46m16. Thời gian sửa cuối là 01h46m34, trước khi nén SQLite P0 tại thư mục tests. Dung lượng tệp giảm 8 MiB so với P0. [So sánh chỉ đọc](../../../tests/runtime/lambda2_a18/p8-disk-compare.json) xác nhận SHA-256 ảnh P0 sau giải nén, so sánh 18.531 khối dữ liệu cấp phát theo bảng BAT và phát hiện 42 khối khác. Chưa phát lại nhật ký VHDX, chưa quy chênh lệch cho tệp hay tiến trình nào. Không kết luận mất dữ liệu. 248 tệp nguồn dự án khớp. GO-MO ở trạng thái tắt khi kiểm tra. Giữ HOLD, không ghi đè bất kỳ ảnh nào.

Ngày 21/12/2026. Gói dùng nội bộ, chứa dữ liệu thử và bản mã nguồn đóng băng. Không gửi ra ngoài. Giữ V1 và bản sao hiện tại. Chỉ cài lên một bản sao sạch khác với cùng tên distro trên máy thử tách biệt. Không chạy đồng thời hai distro có chung cổng.

## Điều kiện máy đích

- WSL2 có systemd, tài khoản gomo và mysql, cùng bố cục Linux như GO-MO-P0. Cần Python 3.10, môi trường /opt/gomo/recovery/current, Kafka và kafka-python dưới /opt/gomo, Java 17, mysqld, thư viện Arrow và tzdata đã cài trong /var/lib/gomo/m10-test-deps. Không tải thêm gói khi khởi chạy.
- Để xử lý đợt mới cần Hadoop, HDFS, Hive, Metastore, Kafka, quyền tương ứng và ổ /mnt/d. Cổng 28880–28882 dành cho đọc, 28879 và 39092–39093 dành cho đợt xử lý. Bản đóng gói chưa thay thế phần cài đặt hạ tầng này.
- Trước cài cần ít nhất 27 GiB trống cả bên Linux và ổ D. Không để sẵn /opt/gomo-p8, /var/lib/gomo-p8, /var/lib/gomo/v2/e2e9636 hoặc đơn vị gomo-p8-* trên máy đích. Trình cài từ chối ghi đè.
- Dữ liệu mồi có phiên e2e9636, hàng đợi đã hoàn tất và kho phục vụ 180 phút. Bản này không sao lưu toàn bộ Raw, Hive, trạng thái nhóm Kafka hay lịch sử V1.

## Cài đặt trên máy thử sạch

Kiểm tra hai mã SHA-256 dưới đây với nguồn tin cậy trước khi chạy bất kỳ tệp nào. Trong thư mục đã giải nén trên Linux GO-MO-P0, dùng root và thực hiện theo thứ tự.

```bash
sha256sum unpack.py p8-offline-1797792708217942256.tar.gz
# unpack.py     da1ad1dc2844a9b10dad40c3483bcb98c00907949a7bbbfc54f0242fce7be832
# tar.gz        51d3855fb40b0a96568f27620da85c63b2a029768f5f01a22037b3d5fdab981b
python3 -B unpack.py p8-offline-1797792708217942256.tar.gz 51d3855fb40b0a96568f27620da85c63b2a029768f5f01a22037b3d5fdab981b
systemctl is-active gomo-p8-worker gomo-p8-feed gomo-p8-serve gomo-p8-watch.timer
python3 -B /opt/gomo-p8/lambda2/p8/resident/inspect_service.py
```

Chờ MySQL kiểm tra 14 bảng trước khi kiểm tra HTTP. Dự kiến 180 phút, 53.268 điểm và 3 giờ khớp. Nếu không đạt, giữ lưu lượng ở hệ thống cũ. Chỉ trên máy thử vừa cài, dừng gomo-p8-watch.timer trước rồi dừng gomo-p8-feed, gomo-p8-worker và gomo-p8-serve. Giữ dữ liệu để điều tra. Chưa có lối tắt đăng nhập trên máy mới. Nếu cần tự mở WSL sau đăng nhập, giữ thư mục đã giải nén ở đường dẫn cố định và chạy startup.ps1 install bằng PowerShell trên máy thử sau khi kiểm tra xung đột.

## Phạm vi kiểm thử

Bài thử dùng hệ thống tệp tạm, mạng chỉ có loopback, che ổ D và đường dẫn dữ liệu hiện tại. Chạy trực tiếp worker, feed và máy chủ đọc trong vùng riêng, không đăng ký các đơn vị systemd lên máy đang hoạt động. Đây là bài kiểm tra phục hồi và tiếp nhận rút gọn. Chưa kiểm tra kích hoạt systemd trên máy sạch, chuyển quyền ghi hoặc chạy đủ ba giờ dữ liệu mới với hạ tầng tách biệt.
