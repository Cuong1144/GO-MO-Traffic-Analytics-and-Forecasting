# P8 · Dịch vụ thường trực trên GO-MO-P0

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../../V2_CA_NHAN.md).

[agent.py](agent.py) xử lý hàng đợi. [gateway.py](gateway.py) phục vụ giao diện. [dashboard_snapshot.py](dashboard_snapshot.py) tổng hợp trạng thái. Các dịch vụ dưới đây thuộc bản cài thử `/opt/gomo-p8`.

- [Dashboard](http://127.0.0.1:28880/) và [API tiến độ](http://127.0.0.1:28880/api/runtime) chỉ lắng nghe trên loopback. Phần trên trang cho biết đợt đang xử lý. Bảng số liệu và ảnh chụp M17 ở cuối trang thuộc đợt đã xác minh.
- `gomo-p8-feed.service` quét `/var/lib/gomo-p8/inbox` mỗi 5 giây. Ghi tệp tạm rồi đổi tên nguyên tử thành `<phút Unix UTC 8 chữ số>.jsonl.gz`. Mỗi tệp chứa 180 phút liên tiếp bắt đầu đúng đầu giờ, ba giờ khác nhau trong cùng ngày Madrid. Mỗi phút có đủ 4.439 cảm biến theo thứ tự trong `/opt/gomo-p8/tests/runtime/lambda2_a18/e2e2/axis.json`. Mỗi dòng chứa sensor_id, event_time dạng ISO UTC, interval_min bằng 1, traffic_intensity, sensor_occupancy, avg_speed, read_error, is_interpolated. Giữ tệp bất biến. Tệp sai nội dung được chuyển sang rejected. Mỗi phút bắt đầu chỉ nhận một lần.
- `gomo-p8-worker.service` đọc SQLite tại `/var/lib/gomo-p8/queue.db`. Luồng sensor dùng tệp đã kiểm SHA-256. Lệnh submit tạo đợt mô phỏng riêng. Chưa kết nối thiết bị bên ngoài.
- `gomo-p8-serve.service` giữ cổng 28880 và luân phiên hai cổng nội bộ 28881, 28882. MySQL kiểm tra 14 bảng trước khi chuyển truy vấn. Giữ dữ liệu phiên đã xác minh trong /var/lib/gomo/v2. Khi khởi động nguội có thể gặp HTTP 503 trong khi dựng phiên đầu tiên.
- `gomo-p8-watch.timer` kiểm tra mỗi khoảng 30 giây. Khi API lỗi kéo dài và dịch vụ đã chạy trên 420 giây, timer yêu cầu khởi động lại dịch vụ.
- M07 dùng timer riêng cho từng đợt. Worker không phát triển thêm các tác vụ khi dung lượng trống dưới 18 GiB. Mỗi mã yêu cầu được nhận một lần. Sau sự cố, chạy lại từ đầu với mã đợt khác, tối đa ba lần tính cả lần đầu. Bảo toàn đầu ra dở để đối chiếu. Cần theo dõi dung lượng trước khi chạy nhiều đợt.

## Phục hồi

Kiểm tra [dung lượng](capacity.py), [khởi động lại](check_reboot.py) và [quyền phục vụ](handover.py) trước khi đánh giá lượt thử.

[Biên bản](NGHIEM_THU.md) · [Gói ngoại tuyến](GOI_DOC_LAP.md) · [Điều kiện chuyển và quay lui](CHUYEN_VAN_HANH.md)
