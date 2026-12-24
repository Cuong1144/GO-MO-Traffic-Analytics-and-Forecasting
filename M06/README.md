# M06 · Phân tích dữ liệu theo lượt chạy

> Lượt V2 đã nghiệm thu dùng Hive SQL theo lịch M07. Pig thuộc luồng phân tích nền V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

Plan Analytics chốt các phân vùng `_CLEAN_READY` cùng snapshot và phiên bản metadata Sensors. Ca chạy Raw dùng giờ đích vừa được Verify Clean xác nhận. Ca chạy lại nhận danh sách manifest Clean và có thể chọn một bản Recovered đã công bố. Danh sách giờ trong manifest quyết định phạm vi của cả hai nhánh và của tổng theo ngày.

## Bộ đầu vào dùng chung

M06 xác minh SHA-256 của các tệp Clean, sao chép đúng phiên bản và ghi ORC Snappy theo `run_id`. Mỗi khóa `(sensor_id, entry_date)` có tối đa một dòng. Các cột Clean giữ số đo và cờ nguồn. Các cột `selected_*` ghi giá trị đưa vào phân tích. Các cột `*_source` và `*_recovery_reason` ghi nguồn và lý do điền theo chỉ số.

M06 chỉ dùng các ô từ `_RECOVERED_READY` có đúng phiên bản Clean, snapshot, metadata và mô hình. Quan sát gốc hợp lệ của M09 được ưu tiên, kể cả số 0. Tại ô M09 được phép điền, giá trị ước tính thay cho giá trị thiếu, nội suy nguồn hoặc số đo đã bị quy tắc M09 loại. Mốc vắng toàn bộ chỉ được thêm khi bằng chứng `prepared` ghi `eligibility=expected`, mặt nạ quan sát bằng 0 và `reason=absent_row`. Checksum của bằng chứng này nằm trong bản công bố M09. Tốc độ tiếp tục lấy từ Clean.

Hive và Pig cùng đọc `analytics_input/meta/manifest.json` và xác minh SHA-256 do Plan Analytics truyền. Hai nhánh dùng cùng đường dẫn ORC, phạm vi giờ và giá trị đã chọn. Sau Join, M08 đối chiếu lưu lượng theo giờ và sao chép cả hai nhóm kết quả, manifest đầu vào và báo cáo độ phủ.

## Chỉ tiêu và nguồn số đo

- Hive có năm bảng hiện hành và bảng `measurement_coverage`. Bảng độ phủ ghi số ô gốc, nội suy nguồn, mô hình và thiếu cho từng chỉ số theo giờ và theo phạm vi đã công bố trong ngày. Mẫu số là số khóa trong bộ đầu vào của lượt chạy, gồm các mốc vắng đã được phép bổ sung. Các đầu ra hiện hành dùng tên cột `clean_rows` cho số khóa đầu vào. Manifest lưu riêng số khóa Clean trước khi ghép và số khóa sau khi ghép. Khi chưa có số mô hình được duyệt, giá trị Clean vẫn theo quy tắc sử dụng của luồng gốc. Cờ lỗi và cờ nội suy gốc đi kèm số đo.
- Lượt xe được tính bằng lưu lượng xe/giờ nhân `0,25` cho mỗi mốc 15 phút. Báo cáo ghi tổng lượt xe, số lượt xe do mô hình đóng góp và tỷ lệ của phần đó trong tổng. Khi tổng bằng 0, tỷ lệ để trống. `included_hours` áp dụng cho cả dòng tổng theo ngày `DAY`.
- Pig đính kèm nguồn của giá trị hiện tại và giá trị nền ở `traffic_variation`. `traffic_levels` ghi nguồn độ chiếm dụng và tốc độ kèm hai cờ nguồn. Biến động yêu cầu hai mốc liền nhau. Tín hiệu ùn tắc dùng độ chiếm dụng và tốc độ đo gốc theo tiêu chí hiện hành. Phép đối chiếu lưu lượng so sánh tổng DECIMAL và số ô của từng nguồn theo giờ.

## Chạy trên GO-MO

Chạy app Oozie đã triển khai với `M07/run.sh workflow --version <version> --window year=YYYY/month=MM/day=DD/hour=HH`. Để chạy lại các phiên bản đã chốt, truyền `--analytics-request <đường dẫn JSON trên HDFS>` và dùng cấu trúc dưới đây. `recovered` có thể là `null`.

```json
{
  "date_madrid": "2024-07-08",
  "clean": [{"marker": "/gomo/example/_CLEAN_READY", "clean_version": "<sha256>"}],
  "recovered": "/gomo/example/recovery_id=<sha256>/_RECOVERED_READY"
}
```

Manifest, ORC dùng chung và đầu ra đang chạy nằm dưới `/gomo/oozie/m07/runs/<run_id>`. Bản lưu M08 nằm ở `/gomo/results/archive/year=YYYY/month=MM/day=DD/run_id=<run_id>`. `report/measurement_coverage.csv` có thể xuất bằng `M08/run.sh export`.

Nhật ký Oozie, manifest đầu vào và kết quả đối chiếu Hive/Pig được lưu trong [hồ sơ kiểm thử tích hợp](../tests/runtime/m06_20261208/README.md).
