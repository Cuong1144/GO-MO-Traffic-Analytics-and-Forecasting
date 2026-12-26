# M06 · Phân tích dữ liệu theo lượt chạy

> Lượt V2 đã nghiệm thu dùng Hive SQL theo lịch M07. Pig thuộc luồng phân tích nền V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

[shared.py](shared.py) tạo một bộ ORC cho [Hive](hive/README.md) và [Pig](pig/README.md). Hai nhánh đọc cùng manifest và xác minh SHA-256 trước khi xử lý. Sau khi cả hai hoàn tất, [M08](../M08/README.md) đối chiếu theo giờ và lưu kết quả cùng báo cáo độ phủ.

## Chọn số đo

- Mỗi khóa `(sensor_id, entry_date)` có tối đa một dòng. Giữ quan sát gốc hợp lệ, kể cả số 0. Tốc độ lấy từ Clean.
- Chỉ nhận `_RECOVERED_READY` khớp phiên bản Clean, snapshot, metadata và mô hình. Với mốc vắng toàn bộ, cần `eligibility=expected`, mặt nạ 0 và `reason=absent_row`.
- Tra `*_source` và `*_recovery_reason` để biết nguồn từng giá trị. [Quy tắc M09](../M09/README.md).

## Chạy lại một phiên bản

Dùng [workflow M07](../M07/README.md) với `--analytics-request <đường dẫn JSON trên HDFS>`. Ví dụ dưới đây có dữ liệu khôi phục. Đặt `recovered` thành `null` nếu chỉ dùng Clean.

```json
{
  "date_madrid": "2024-07-08",
  "clean": [{"marker": "/gomo/example/_CLEAN_READY", "clean_version": "<sha256>"}],
  "recovered": "/gomo/example/recovery_id=<sha256>/_RECOVERED_READY"
}
```

Manifest, ORC dùng chung và đầu ra đang chạy nằm dưới `/gomo/oozie/m07/runs/<run_id>`. Bản lưu M08 nằm ở `/gomo/results/archive/year=YYYY/month=MM/day=DD/run_id=<run_id>`. `report/measurement_coverage.csv` có thể xuất bằng `M08/run.sh export`.
