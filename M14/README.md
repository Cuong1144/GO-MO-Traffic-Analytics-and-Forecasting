# M14 · Làm sạch và tổng hợp theo thời điểm đo

> V2 dùng G02–G04 với Kafka riêng theo lượt. Cả G05 và G08 đọc W2. Các lệnh chạy worker riêng bên dưới thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

## Từ Raw đến W2

- **G02** dùng [clean.py](clean.py) kiểm tra schema và khóa `(stream_id, sensor_id, event_time UTC, interval_min)`. Số 0 hợp lệ với lưu lượng và độ chiếm dụng. Tách bản phát lại khỏi bản xung đột.
- **G03** cập nhật thống kê phút W1 trong SQLite cho [M11](../M11/README.md).
- **G04** dùng [windows.py](windows.py) tổng hợp từng chỉ số trên khoảng 15 phút. Nguồn đã có độ phân giải 15 phút được chuyển tiếp một lần.

## Thời điểm chốt

- Mỗi lượt đọc ghi nhận offset cuối của ba partition. G03 và G04 chờ đọc tới các offset đó trước khi xét chốt. Mỗi luồng có mốc tiến độ riêng theo thời điểm đo lớn nhất đã thấy. Thời gian lưu theo UTC, hiển thị theo Madrid. `--live-clock` cho phép dùng thêm thời gian máy cho luồng `sensor_*` đang đo trực tiếp. Không bật tùy chọn này khi phát lại dữ liệu cũ.
- Chốt khi tiến độ đạt cuối khoảng cộng `--grace` phút. Mặc định 0, có thể tăng để nhận dữ liệu muộn. Nhãn 10:14 vẫn chưa chứng minh đã qua 10:15. Khi hết dữ liệu phát lại, dùng `--once --stream <tên đầy đủ> --through <thời điểm>` cho G03 và G04. Ví dụ với `--grace 2` cần tiến tới 10:17 để chốt W2 nhãn 10:00. Chỉ khai báo tiến độ khi đã phát xong và G02 đã chuyển đủ Clean. `--stream` chọn luồng được bổ sung mốc tiến độ, các luồng khác vẫn được đọc bình thường.
- Bản mới sau khi đã chốt được ghi vào `gomo.dlq` với lý do `late_after_close`. Không ghi đè cửa sổ đã công bố. Một khoảng hoàn toàn không có sự kiện sẽ không tự sinh số đo. Mỗi luồng dùng một độ phân giải.

[worker.py](worker.py) ghi vị trí đọc và dữ liệu chờ xuống SQLite trước khi xác nhận Kafka. Khi mở lại, worker gửi tiếp đầu ra đang chờ và tiếp tục xét chốt từ trạng thái đã lưu. Nếu dừng giữa xác nhận gửi và xóa bản chờ thì Kafka có thể nhận lại cùng ID. G03 và G04 kiểm tra trùng. G05 kiểm tra trùng khi tiếp nhận W2. Không xóa SQLite khi giữ nguyên offset Kafka. Chưa có chính sách tự dọn lịch sử hay chuyển trạng thái giữa nhiều máy.

## Chạy thử một cửa sổ hoàn chỉnh

Các lệnh này gửi vào topic thật. Dùng tên luồng mới khi muốn tách dữ liệu demo. Dừng worker thường trực của cùng nhóm trước khi chạy `--once`.

```powershell
wsl -d GO-MO -u gomo -- bash M13/run.sh simulate --stream demo14 --start 2022-01-01T10:00 --minutes 15
wsl -d GO-MO -u gomo -- bash M14/run.sh G02 --db /var/lib/gomo/m14/clean.sqlite --once
wsl -d GO-MO -u gomo -- bash M14/run.sh G03 --db /var/lib/gomo/m16/dashboard.sqlite --once --stream sim_demo14 --through 2022-01-01T10:15
wsl -d GO-MO -u gomo -- bash M14/run.sh G04 --db /var/lib/gomo/m14/aggregation.sqlite --once --stream sim_demo14 --through 2022-01-01T10:15
wsl -d GO-MO -u gomo -- bash M11/run.sh --read-only --db /var/lib/gomo/m16/dashboard.sqlite --port 8767
```

Mở [M11](http://127.0.0.1:8767/) và chọn `sim_demo14`, ID `1001`. Với nguồn 15 phút, chỉ chạy G02 và G04 để có dữ liệu cho G05. Trong chế độ liên tục chạy từng nhóm ở cửa sổ riêng, bỏ `--once`, `--stream` và `--through`.

[Kiểm thử M14](../tests/check_m14.py) · [Luồng V2](../lambda2/p8/e2e/stream.py)
