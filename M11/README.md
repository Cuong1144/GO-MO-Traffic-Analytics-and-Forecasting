# M11 · Dashboard và đối chiếu theo giờ

[Dashboard V2](../gomo.py) hiển thị tiến độ của lượt hiện tại. [Trang chi tiết](http://127.0.0.1:28888/details) giữ lượt đã xác minh gần nhất. Kiểm tra mã luồng trước khi so sánh hai trang. [Hướng dẫn mở V2](../V2_CA_NHAN.md).

## Dữ liệu hiển thị

- [Thống kê phút](realtime.py) gồm trung bình và số mẫu theo cửa sổ 5, 15, 30 và 60 phút.
- [Dự báo](../M10/README.md) gắn với cảm biến, mốc chốt và thời điểm đích. Phân biệt số đo thực tế với giá trị do mô hình tạo.
- [Đối chiếu V2](../lambda2/p8/e2e/dashboard.py) so sánh 60 phút với kết quả giờ đã qua M08. [M17](../M17/README.md) theo dõi tiến độ Kafka trong lúc xử lý.

## Mở riêng M11 trên V1

Chạy từ gốc dự án trong WSL GO-MO với Python đã có phụ thuộc của M10. Dùng vị trí SQLite trên filesystem Linux của WSL.

~~~bash
bash M11/run.sh --db /var/lib/gomo/realtime/live.sqlite
~~~

Mở [dashboard cục bộ](http://127.0.0.1:8765/). Chọn luồng, lượt dự báo và ID cảm biến. API trả cùng số liệu qua `/api/status?stream=<luồng>&sensor=<ID>&forecast_sensor=<ID>&forecast_id=<sha256>`. Các bộ lọc có thể bỏ trống để xem kết quả mới nhất. Gốc Forecast mặc định là `/gomo/forecast`. Truyền `--forecast-root` một hoặc nhiều lần để sử dụng các vùng Forecast đã chọn.

Với cụm V1 do [M00](../M00/README.md) quản lý, dùng cổng 8767 và kho SQLite chung với G06.

## Kiểm tra

~~~bash
python -B -m unittest -v M11.test_realtime M10.test_m10
~~~

Bộ thử bao phủ số 0 hợp lệ, cảm biến vắng, bản ghi lỗi và trùng, lô đến lệch thứ tự, gửi lại, giao dịch bị gián đoạn và hai lượt dự báo có chân trời giao nhau. `tests/check_m11_live.py` đối chiếu dashboard và SQLite với luồng mô phỏng 300 cảm biến và ORC thực trên HDFS.
