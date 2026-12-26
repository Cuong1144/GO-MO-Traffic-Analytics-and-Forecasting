# M03 · Nhập Sensors qua MySQL và Sqoop

[import_sensors.py](import_sensors.py) kiểm tra ID và kiểu dữ liệu trước khi nạp danh mục vào MySQL. Sqoop xuất CSV sang HDFS. M03 so từng trường giữa ba nguồn rồi đăng ký snapshot trong Hive.

> V2 nhập trực tiếp danh mục Sensors từ CSV cùng thông tin M01. Quy trình Sqoop bên dưới thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u root -- bash M03/run.sh
```

Tệp mặc định là `data/traffic_sensors.csv`. Dùng `--csv` để chọn tệp khác. Nội dung mới tạo `snapshot_id` mới theo SHA-256. Khi chạy lại cùng tệp, M03 xác minh và dùng lại bản đã công bố.

## Điều kiện bàn giao

- [M05](../M05/README.md) chọn đúng snapshot trong `gomo_raw.sensors`. [Truy vấn Hive](verify_join.hql) đã ghép đủ 70.688 dòng Traffic với danh mục 5.258 ID.
- [sensor_metadata.py](sensor_metadata.py) kiểm tra SHA-256 của CSV và [danh mục M01](../M01/coverage/manifest.json). [M07](../M07/README.md) ghim phiên bản metadata cùng Clean.
- Khi CSV thiếu lịch hoạt động và thời gian hiệu lực, giữ `operating_metadata.status=unknown`. Xem [ca kiểm thử](test_sensor_metadata.py).
