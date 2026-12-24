# M03 · Nhập Sensors qua MySQL và Sqoop

> V2 nhập trực tiếp danh mục Sensors từ CSV cùng thông tin M01. Quy trình Sqoop bên dưới thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

Tệp Sensors được kiểm tra cột, kiểu số, khóa ID và các trường bắt buộc trước khi nạp vào `gomo_sensors.traffic_sensors`. MySQL dùng khóa chính `(snapshot_id, id)`, bảo đảm mỗi ID xuất hiện một lần trong từng snapshot. Một tệp có nội dung mới tạo snapshot mới dựa trên SHA-256. Các phiên bản cũ được giữ để có thể tham chiếu lại.

Sqoop kết nối MySQL trên cổng `13306` bằng tài khoản chỉ đọc `gomo_sqoop`, Connector/J của M00 và tệp mật khẩu trong Linux. Một mapper ghi CSV không tiêu đề, giữ tên có dấu phẩy và xuất NULL dưới dạng trường rỗng. Script so sánh tập ID và toàn bộ giá trị từng dòng từ CSV gốc, MySQL và HDFS, sau khi chuẩn hóa cách trình bày số. Kết quả hợp lệ được công bố ở `/gomo/raw/sensors/snapshot_id=<mã_snapshot>` rồi đăng ký vào `gomo_raw.sensors`. Khi chạy lại cùng tệp, script xác minh snapshot hiện có và dùng lại. Nếu Sqoop đã hoàn thành ở vùng chờ, script có thể tiếp tục công bố sau khi đối chiếu lại. [Tài liệu Sqoop](https://sqoop.apache.org/docs/1.4.7/SqoopUserGuide.html).

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u root -- bash M03/run.sh
```

Mặc định script đọc `data/traffic_sensors.csv`. Dùng `--csv` khi có danh mục mới. M05 chọn rõ snapshot cần xử lý trong câu SQL. Snapshot đã xác minh hiện tại là `sqoop_daa556f2647ede7977bd2b0c`. Snapshot do M04 nạp thủ công có mã khác và được giữ riêng.

Kết quả thực tế gồm 5.258 dòng Sensors, 5.258 ID duy nhất và 313 tên có dấu phẩy. Khi chạy lại, script dùng lại snapshot và xác nhận đúng số bản ghi. Bài kiểm thử kết hợp kiểm tra 70.688 dòng Traffic, 70.688 khóa `(sensor_id, entry_date)` duy nhất và 70.688 dòng khớp với snapshot Sqoop. [Truy vấn Hive](verify_join.hql) · [Kết quả](runtime/join.tsv).

## Hồ sơ khả năng đo và lịch hoạt động

M03 dùng [danh mục M01 theo tháng](../M01/coverage/manifest.json) nếu SHA-256 của Sensors CSV khớp. Script đối chiếu SHA-256 của danh mục từng năm và lưu kèm nguồn khai báo khả năng đo có thời hạn, nếu hồ sơ M01 có tham chiếu. Dùng `--capability-manifest` để chọn hồ sơ khác và `--capability-source` để chỉ vị trí CSV khai báo gốc. Nếu chưa có hồ sơ khớp với snapshot, gói metadata ghi `capability_status=unknown`.

M03 ghi gói dưới `/gomo/raw/sensor_metadata/snapshot_id=<snapshot>/version=<sha256>/manifest.json`. `version` là SHA-256 của manifest. Manifest ghi SHA-256 Sensors CSV, dấu đối chiếu toàn bộ dòng Sensors đã chuẩn hóa và các tệp M01 trong gói. M03 kiểm tra lại gói khi dùng lại. `_DEFAULT` ghim phiên bản metadata đầu tiên đã công bố. Khi thêm lịch hoặc hồ sơ M01 mới, M03 in `metadata_version` mới để truyền vào `M07/run.sh ... --metadata-version <sha256>`.

Sensors CSV GO-MO hiện tại thiếu lịch hoạt động và thời gian hiệu lực. Manifest ghi `operating_metadata.status=unknown`. Bằng chứng quan sát và giới hạn tốc độ trong Sensors vẫn được lưu để tra cứu. Với nguồn có lịch, truyền `--operating-metadata <tệp.json>` theo cấu trúc sau. Thay `sensor_source_sha256` bằng SHA-256 của CSV thực tế.

```json
{
  "schema_version": 1,
  "sensor_source_sha256": "daa556f2647ede7977bd2b0c800a4d1e7fa3db5c2eb30a80048322be81b63407",
  "source": "reference to the operating schedule",
  "records": [
    {
      "sensor_id": 0,
      "effective_from": "2022-01-01T00:00:00+01:00",
      "effective_until": "2022-02-01T00:00:00+01:00",
      "schedule": {
        "timezone": "Europe/Madrid",
        "windows": [{"weekday": 1, "start": "07:00", "end": "20:00"}]
      }
    }
  ]
}
```

Thời điểm hiệu lực dùng ISO 8601 có độ lệch UTC. `effective_until` và giờ kết thúc lịch là cận loại trừ. `weekday` dùng ISO 1–7 và cửa sổ dùng lưới 15 phút. Chia lịch qua nửa đêm thành hai cửa sổ. Trường vắng mặt có giá trị `null`, cảm biến chưa có thông tin vẫn giữ trạng thái chưa xác minh. M07 ghim đường dẫn và SHA-256 metadata cùng phiên bản Clean để lượt khôi phục có thể kiểm tra lại.
