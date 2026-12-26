# M08 · Lưu trữ và kiểm tra kết quả

V1 dùng [reconcile.py](reconcile.py) kiểm tra kết quả Hive và Pig theo đầu vào M06. Trong V2, [nhánh xử lý lô](../lambda2/p8/e2e/batch.py) xác minh kết quả theo giờ để [M11](../M11/README.md) đối chiếu với thống kê phút.

## Đối chiếu theo manifest Plan Analytics

- **Đầu vào.** M08 xác minh SHA-256 của manifest và ORC chung, đối chiếu các manifest Clean cùng snapshot cảm biến và kiểm tra marker, phiên bản mô hình, checksum và bằng chứng ô đủ điều kiện của M09 khi có. Khóa, cờ nguồn và giá trị đã chọn được đối chiếu lại với các dòng Clean và Recovered. Số 0 nguồn hợp lệ được giữ cùng xuất xứ của nó.
- **Hive.** Kiểm tra vị trí phân vùng và đối chiếu đủ sáu đầu ra. Các phép đối chiếu gồm phạm vi giờ, số dòng, tổng ngày, panel cảm biến đủ mẫu, thứ hạng giờ, số liệu và metadata vị trí, xếp hạng điểm đo và độ phủ. Tệp ORC phải dùng Snappy và có đúng số dòng.
- **Pig.** Đối chiếu khóa và giá trị của biến động lưu lượng, phân loại giao thông, số mẫu theo cảm biến, cờ bất thường và các đoạn ùn tắc chỉ dùng quan sát gốc. Tổng lưu lượng theo giờ và số ô theo nguồn phải khớp Hive cho cùng phiên bản manifest. Một thư mục sự kiện có thể chứa 0 dòng.
- **Đơn vị và chất lượng.** M08 dùng quy tắc M06 khi đối chiếu số gốc, ô nội suy của GO-MO, ô khôi phục bằng mô hình và ô thiếu. Lượt xe ước tính bằng tổng mức lưu lượng 15 phút chia 4. Manifest lưu tỷ lệ ô khôi phục trên tổng ô trong phạm vi cho từng giờ/chỉ số và tỷ trọng lượt xe khôi phục trên tổng lượt xe ước tính.

## Công bố và tiếp tục sau lỗi

Sau Join, M08 ghim phạm vi, phiên bản, các tham chiếu và checksum hai nhánh trong `m08_publication.json` của lượt Oozie. Sau khi xác minh, M08 sao chép sang staging, đối chiếu checksum và đổi tên thư mục trên HDFS. Manifest bản lưu ghi đường dẫn và checksum ORC chung, snapshot, mã mô hình, trạng thái khôi phục, số ô theo xuất xứ, tỷ lệ khôi phục và checksum của đầu ra, báo cáo.

Nếu lỗi trước khi đổi tên, nhánh phục hồi dùng dữ liệu đã xác minh và tiếp tục sao chép cho cùng lượt. Nếu lỗi sau khi đổi tên, nhánh phục hồi đọc lại cả bản lưu và dùng lại khi checksum khớp. Thay đổi phiên bản, tham chiếu, checksum nguồn, đầu ra hoặc báo cáo làm lần phục hồi báo lỗi đối chiếu. [Mã công bố](analytics.py) · [Mã đối chiếu](shared_checks.py).

## Quy ước chạy lại của luồng archive gốc

M06.A ghi đè phân vùng Hive hoạt động của ngày được chọn. M06.B dùng mã Pig mới cho mỗi lượt công bố. Để giữ trạng thái Hive hiện tại trước khi tính lại, tạo bản lưu M08 trước khi chạy lại M06.A. Sau khi tính lại, chọn mã Pig tương ứng và dùng mã bản lưu M08 mới. Lệnh `archive` từ chối mã đã công bố. Nếu lần chạy bị gián đoạn trước khi công bố, có thể chạy lại cùng mã sau khi tiến trình cũ kết thúc. Thư mục `.staging-…` chưa được công bố và có thể dùng để xem lỗi.

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u gomo -- bash M08/run.sh archive --date 2022-01-01 --pig-run-id m06b_20220101 --run-id m08_20220101_v1
wsl -d GO-MO -u gomo -- bash M08/run.sh export --date 2022-01-01 --run-id m08_20220101_v1 --destination M08/outputs/2022-01-01/m08_20220101_v1
```

Với bản lưu gốc ở trên, thư mục xuất chứa `hourly_traffic.csv`, `top_locations.csv`, `pig_levels.csv`, `pig_anomalies.csv`, `pig_congestion.csv`, `summary.json` và `manifest.json`. Bản lưu schema 3 xuất `measurement_coverage.csv` và `manifest.json`. Lượt xe trong báo cáo là lượt ước tính qua điểm đo trong cửa sổ đã nạp. Tệp sự kiện có hàng tiêu đề kể cả khi số sự kiện bằng 0.

[Kiểm tra đầu vào chung](shared_checks.py) · [Thử đối chiếu M08 và M11](../tests/check_m08_m11.py)
