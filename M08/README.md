# M08 · Lưu trữ và kiểm tra kết quả

Hive và Pig lưu kết quả hoạt động ở hai nhánh HDFS của M06. M08 kiểm tra cả hai nhánh với dữ liệu mà Plan Analytics đã chọn rồi tạo một bản lưu độc lập theo mã lượt chạy.

App Oozie dùng đầu vào chung M06 ghi bản lưu schema 3. Bản lưu có sáu đầu ra mỗi nhánh, bản sao nguyên byte của manifest Plan Analytics và báo cáo độ phủ. Lệnh `export` đọc báo cáo từ cả schema 1, 2 và 3. [Hợp đồng M06](../M06/README.md).

```text
/gomo/results/
├── hive/<bài_toán>/year=YYYY/month=MM/day=DD/
├── pig/year=YYYY/month=MM/day=DD/run_id=<pig_run_id>/<bài_toán>/
└── archive/year=YYYY/month=MM/day=DD/run_id=<archive_run_id>/
    ├── hive/<bài_toán>/          # 5 đầu ra gốc và bảng độ phủ ORC Snappy
    ├── pig/<bài_toán>/           # 5 đầu ra gốc và tổng lưu lượng theo giờ
    ├── report/                  # CSV và JSON phục vụ báo cáo, demo
    ├── analytics_input.json     # manifest Plan Analytics cho luồng dùng ORC chung
    └── manifest.json
```

Tên năm bài toán mỗi nhánh dùng đúng quy ước của M06. Bảng Hive `gomo_hive` trỏ tới dữ liệu hoạt động theo ngày. Đầu ra Pig đã công bố có mã riêng. Mã bản lưu M08 cho biết hai bộ kết quả nào đã qua đối chiếu cùng một trạng thái Clean.

## Đối chiếu theo manifest Plan Analytics

- **Đầu vào.** M08 xác minh SHA-256 của manifest và ORC chung, đối chiếu các manifest Clean cùng snapshot cảm biến và kiểm tra marker, phiên bản mô hình, checksum và bằng chứng ô đủ điều kiện của M09 khi có. Khóa, cờ nguồn và giá trị đã chọn được đối chiếu lại với các dòng Clean và Recovered. Số 0 nguồn hợp lệ được giữ cùng xuất xứ của nó.
- **Hive.** Kiểm tra vị trí phân vùng và đối chiếu đủ sáu đầu ra. Các phép đối chiếu gồm phạm vi giờ, số dòng, tổng ngày, panel cảm biến đủ mẫu, thứ hạng giờ, số liệu và metadata vị trí, xếp hạng điểm đo và độ phủ. Tệp ORC phải dùng Snappy và có đúng số dòng.
- **Pig.** Đối chiếu khóa và giá trị của biến động lưu lượng, phân loại giao thông, số mẫu theo cảm biến, cờ bất thường và các đoạn ùn tắc chỉ dùng quan sát gốc. Tổng lưu lượng theo giờ và số ô theo nguồn phải khớp Hive cho cùng phiên bản manifest. Một thư mục sự kiện có thể chứa 0 dòng.
- **Đơn vị và chất lượng.** M08 dùng quy tắc M06 khi đối chiếu số gốc, ô nội suy của GO-MO, ô khôi phục bằng mô hình và ô thiếu. Lượt xe ước tính bằng tổng mức lưu lượng 15 phút chia 4. Manifest lưu tỷ lệ ô khôi phục trên tổng ô trong phạm vi cho từng giờ/chỉ số và tỷ trọng lượt xe khôi phục trên tổng lượt xe ước tính.

## Công bố và tiếp tục sau lỗi

Sau Join, M08 ghim phạm vi, phiên bản, các tham chiếu và checksum hai nhánh trong `m08_publication.json` của lượt Oozie. Sau khi xác minh, M08 sao chép sang staging, đối chiếu checksum và đổi tên thư mục trên HDFS. Manifest bản lưu ghi đường dẫn và checksum ORC chung, snapshot, mã mô hình, trạng thái khôi phục, số ô theo xuất xứ, tỷ lệ khôi phục và checksum của đầu ra, báo cáo.

Nếu lỗi trước khi đổi tên, nhánh phục hồi dùng dữ liệu đã xác minh và tiếp tục sao chép cho cùng lượt. Nếu lỗi sau khi đổi tên, nhánh phục hồi đọc lại cả bản lưu và dùng lại khi checksum khớp. Thay đổi phiên bản, tham chiếu, checksum nguồn, đầu ra hoặc báo cáo làm lần phục hồi báo lỗi đối chiếu. [Mã công bố](analytics.py) · [Mã đối chiếu](shared_checks.py).

## Kiểm tra luồng archive gốc

- Hive đọc lại năm bảng, kiểm tra tổng theo giờ, tổng ngày, tổng theo cảm biến, thứ hạng và thông tin ORC Snappy.
- Pig đọc lại đủ năm thư mục, so khớp số mẫu từng giờ với M05, kiểm tra cặp mẫu liền trước, nhóm cảm biến và sự liên tục của giai đoạn có dấu hiệu ùn tắc. Một thư mục sự kiện có thể hợp lệ với 0 dòng.
- M08 đọc từ bảng Clean từng khóa cảm biến và thời điểm, đối chiếu giá trị lưu lượng, phân loại và cờ bất thường của Pig. M08 cũng tính lại số mẫu và tổng lượt qua điểm đo theo cảm biến, nhóm cảm biến dùng chung và xếp hạng Hive. Số liệu được xét trong các giờ đã công bố của ngày được chọn.
- Manifest ghi các phân vùng, snapshot cảm biến, số dòng, kích thước và checksum HDFS của dữ liệu nguồn và bản sao. Bản sao phải trùng checksum với các tệp đã kiểm tra. M08 kiểm tra lại nguồn trước khi công bố, rồi đổi tên thư mục tạm HDFS để đưa cả bộ kết quả vào vị trí chính thức. Khi xuất bộ demo, M08 kiểm tra SHA-256 của từng tệp.

## Quy ước chạy lại của luồng archive gốc

M06.A ghi đè phân vùng Hive hoạt động của ngày được chọn. M06.B dùng mã Pig mới cho mỗi lượt công bố. Để giữ trạng thái Hive hiện tại trước khi tính lại, tạo bản lưu M08 trước khi chạy lại M06.A. Sau khi tính lại, chọn mã Pig tương ứng và dùng mã bản lưu M08 mới. Lệnh `archive` từ chối mã đã công bố. Nếu lần chạy bị gián đoạn trước khi công bố, có thể chạy lại cùng mã sau khi tiến trình cũ kết thúc. Thư mục `.staging-…` chưa được công bố và có thể dùng để xem lỗi.

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u gomo -- bash M08/run.sh archive --date 2022-01-01 --pig-run-id m06b_20220101 --run-id m08_20220101_v1
wsl -d GO-MO -u gomo -- bash M08/run.sh export --date 2022-01-01 --run-id m08_20220101_v1 --destination M08/outputs/2022-01-01/m08_20220101_v1
```

Với bản lưu gốc ở trên, thư mục xuất chứa `hourly_traffic.csv`, `top_locations.csv`, `pig_levels.csv`, `pig_anomalies.csv`, `pig_congestion.csv`, `summary.json` và `manifest.json`. Bản lưu schema 3 xuất `measurement_coverage.csv` và `manifest.json`. Lượt xe trong báo cáo là lượt ước tính qua điểm đo trong cửa sổ đã nạp. Tệp sự kiện có hàng tiêu đề kể cả khi số sự kiện bằng 0.

## Nghiệm thu M08.7–M08.9 trên GO-MO

Hai bản lưu HDFS cùng ngày 08/07/2024, khung 20h–23h theo giờ Madrid, được đối chiếu với 383 bản ghi Clean của 24 cảm biến. Mỗi bản lưu có sáu đầu ra Hive và sáu đầu ra Pig.

| Nguồn | Lượt chạy | Khóa cảm biến–thời điểm trong ORC chung | Ô điền bằng mô hình |
| --- | --- | ---: | ---: |
| Clean | `0000001-261208190911099-oozie-gomo-W` | 383 | 0 |
| Clean + Recovered | `0000001-261208154700249-oozie-gomo-W` | 384 | 8 |

- Lô Clean có 379 ô độ chiếm dụng quan sát gốc và 4 ô nội suy của GO-MO. App Oozie `v10-m08-verified` gây lỗi sau khi ghi checkpoint và trước khi công bố. Action `recover-publication` dùng checkpoint và dữ liệu hai nhánh để công bố cùng mã. Workflow kết thúc `SUCCEEDED`. [Manifest bản lưu Clean](runtime/20261208/clean-v10/archive.json) · [Báo cáo độ phủ Clean](runtime/20261208/clean-v10/measurement_coverage.csv) · [Log YARN](runtime/20261208/clean-oozie-recovery.log).
- Lô Recovered điền 3 ô lưu lượng (0,7813%) và 5 ô độ chiếm dụng (1,3021%). Oozie `v9-m08` gây lỗi sau khi đã đổi tên bản lưu. Action `recover-publication` đọc lại checkpoint và bản lưu, rồi workflow kết thúc `SUCCEEDED`. [Manifest bản lưu Recovered](runtime/20261208/recovered/archive.json) · [Manifest Plan Analytics](runtime/20261208/recovered/analytics_input.json) · [Log YARN](runtime/20261208/oozie-recovery.log).
- Trên bản sao HDFS của lô Recovered, M08 từ chối khi đổi nội dung CSV báo cáo và khi đổi nội dung một tệp ORC Hive. Bộ kiểm thử hồi quy M06–M08 đạt 10/10. [Log kiểm tra checksum](runtime/20261208/recovered-v9.log) · [Log hồi quy](runtime/20261208/unit.log).

Cả hai bản lưu nằm dưới `/gomo/results/archive/year=2024/month=07/day=08/`, trong thư mục `run_id=<mã lượt chạy>`. Để kiểm tra lại cùng lượt Recovered, chạy từ PowerShell tại thư mục gốc.

```powershell
wsl -d GO-MO -u gomo -- bash -lc 'source M00/env.sh && python3 -B -m tests.check_m08_shared 0000001-261208154700249-oozie-gomo-W after-archive M08/runtime/20261208/recovered'
```

## Kết quả đã xác minh

Bản lưu `m08_20220101_v1` chứa đủ 5 đầu ra Hive và 5 đầu ra Pig, đối chiếu với 70.688 bản ghi Clean của 4.418 cảm biến trong các giờ 00–03 ngày 01/01/2022. Kiểm tra lưu lại cùng mã đã từ chối ghi đè. Hai nhánh và manifest được lưu cùng nhau tại `/gomo/results/archive/year=2022/month=01/day=01/run_id=m08_20220101_v1`. [Nhật ký đối chiếu](archive-result.log).

Bộ demo đã xuất về `M08/outputs/2022-01-01/m08_20220101_v1/`. Sáu tệp dữ liệu trùng SHA-256 của bản lưu. Năm CSV có số dòng dữ liệu lần lượt là 4 theo giờ, 10 vị trí xếp hạng, 4 mức giao thông, 57 mẫu bất thường và 0 giai đoạn có dấu hiệu ùn tắc. [Tổng quan số liệu](outputs/2022-01-01/m08_20220101_v1/summary.json) · [Manifest](outputs/2022-01-01/m08_20220101_v1/manifest.json).

## Liên kết bản lưu v3 với nguồn G01

[sources.py](sources.py) được M11 gọi khi phát hiện bản lưu mới. Với từng giờ trong `analytics_input.json`, bộ đọc lần theo marker Clean đến phân vùng Raw đã chốt và kiểm tra biên nhận G01. [M11](../M11/README.md) lưu liên kết theo từng luồng và giờ. Không cần sửa manifest đã công bố hay triển khai lại workflow Oozie. Cần giữ các tham chiếu Clean, cửa sổ M07, Raw và biên nhận G01 trên HDFS để tạo lại liên kết.
