# P8 · Dịch vụ thường trực trên GO-MO-P0

> Tài liệu diễn tập trên P0 trước đây. Máy GO-MO-P0 đã được gỡ. Xem [kiến trúc hiện hành](../../../PHAN_RA_KIEN_TRUC_GO_MO.md) và [lệnh khởi động V2](../../../V2_CA_NHAN.md). Các lệnh P0 dưới đây chỉ dùng để tra cứu lịch sử.

Gói Linux đặt tại `/opt/gomo-p8`. Mã, checkpoint, tệp Sensors, thư viện dự án và các biên nhận đầu vào được sao chép riêng. Các worker dùng Kafka tạm theo đợt, HDFS và Hive của bản sao, môi trường Python và Java đã cài trên GO-MO-P0. Cần bảo toàn các phụ thuộc này và vùng dữ liệu trên bản sao. Không thay đổi nhóm đọc, cổng hoặc dịch vụ V1.

## Vận hành

- [Dashboard](http://127.0.0.1:28880/) và [API tiến độ](http://127.0.0.1:28880/api/runtime) chỉ lắng nghe trên loopback. Phần trên trang cho biết đợt đang xử lý. Bảng số liệu và ảnh chụp M17 ở cuối trang thuộc đợt đã xác minh.
- `gomo-p8-feed.service` quét `/var/lib/gomo-p8/inbox` mỗi 5 giây. Ghi tệp tạm rồi đổi tên nguyên tử thành `<phút Unix UTC 8 chữ số>.jsonl.gz`. Mỗi tệp chứa 180 phút liên tiếp bắt đầu đúng đầu giờ, ba giờ khác nhau trong cùng ngày Madrid. Mỗi phút có đủ 4.439 cảm biến theo thứ tự trong `/opt/gomo-p8/tests/runtime/lambda2_a18/e2e2/axis.json`. Mỗi dòng chứa sensor_id, event_time dạng ISO UTC, interval_min bằng 1, traffic_intensity, sensor_occupancy, avg_speed, read_error, is_interpolated. Giữ tệp bất biến. Tệp sai nội dung được chuyển sang rejected. Mỗi phút bắt đầu chỉ nhận một lần.
- `gomo-p8-worker.service` đọc SQLite tại `/var/lib/gomo-p8/queue.db`. Luồng sensor dùng tệp đã kiểm SHA-256. Lệnh submit tạo đợt mô phỏng riêng. Chưa kết nối thiết bị bên ngoài.
- `gomo-p8-serve.service` giữ cổng 28880 và luân phiên hai cổng nội bộ 28881, 28882. MySQL kiểm tra 14 bảng trước khi chuyển truy vấn. Giữ dữ liệu phiên đã xác minh trong /var/lib/gomo/v2. Khi khởi động nguội có thể gặp HTTP 503 trong khi dựng phiên đầu tiên.
- `gomo-p8-watch.timer` kiểm tra mỗi khoảng 30 giây. Khi API lỗi kéo dài và dịch vụ đã chạy trên 420 giây, timer yêu cầu khởi động lại dịch vụ.
- M07 dùng timer riêng cho từng đợt. Worker không phát triển thêm các tác vụ khi dung lượng trống dưới 18 GiB. Mỗi mã yêu cầu được nhận một lần. Sau sự cố, chạy lại từ đầu với mã đợt khác, tối đa ba lần tính cả lần đầu. Bảo toàn đầu ra dở để đối chiếu. Cần theo dõi dung lượng trước khi chạy nhiều đợt.
- Đã cài lối tắt Startup cho người dùng hiện tại. Sau khi đăng nhập Windows, lệnh start kiểm tra GO-MO và các cổng trước khi mở distro. Nếu phát hiện xung đột, lệnh thoát. Không mở GO-MO song song. Giữ nguyên đường dẫn dự án. Dịch vụ không xử lý khi máy ngủ. Dùng `./lambda2/p8/resident/startup.ps1 check` để kiểm tra lối tắt, dùng install để tạo lại.

## Lệnh PowerShell 7 tại gốc dự án

```powershell
./lambda2/p8/resident/clone.ps1 status
./lambda2/p8/resident/clone.ps1 start
./lambda2/p8/resident/clone.ps1 submit -Request demo02
./lambda2/p8/resident/clone.ps1 pause
./lambda2/p8/resident/clone.ps1 resume
```

Dùng từng lệnh theo nhu cầu. `start` kiểm tra GO-MO gốc đang tắt rồi giữ GO-MO-P0 mở. `pause` dừng riêng worker, nếu đang xử lý thì lần tiếp theo sẽ dùng một lượt thử mới. Để xem tiến độ trực tiếp khi đang chuyển phiên, mở API tiến độ sau khi Dashboard đã lên. `status` đối chiếu ID, số phút, số điểm dự báo và báo cáo ba giờ, nên có thể báo chưa khớp trong lúc đổi phiên.

## Cài và quay lui

Bản sao này đã cài. Trên bản sao mới có cùng dữ liệu P0–P8 và e2e2 đã xác minh, chạy `python -B -m lambda2.p8.e2e.review e2e2` ở Windows trước khi dùng `wsl.exe -d GO-MO-P0 -u root -- python3 -B lambda2/p8/resident/install.py`. Trình cài từ chối ghi đè bản đã tồn tại.

Nếu cần thu hồi dịch vụ mới, chờ worker rảnh, dừng timer kiểm tra trước, rồi dừng riêng worker và Dashboard. Không xóa dữ liệu hay dừng toàn bộ WSL.

```powershell
./lambda2/p8/resident/startup.ps1 remove
wsl.exe -d GO-MO-P0 -u root -- systemctl disable --now gomo-p8-watch.timer gomo-p8-feed.service
wsl.exe -d GO-MO-P0 -u root -- systemctl disable --now gomo-p8-worker.service gomo-p8-serve.service
```

Phiên giữ WSL sẽ tự thoát khi worker bị vô hiệu hóa. Để bật lại sau khi vô hiệu hóa, dùng `systemctl enable --now` cho đúng bốn đơn vị trên GO-MO-P0 trước lệnh `start`.
