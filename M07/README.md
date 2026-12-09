# M07 · Điều phối GO-MO bằng Apache Oozie

Coordinator đánh giá lịch mỗi 15 phút theo múi giờ Europe/Madrid. Tại mỗi mốc lịch, `coord:current(-1)` chọn giờ đã đóng gần nhất. Ví dụ, các mốc Madrid 04:00, 04:15, 04:30 và 04:45 cùng đến hạn với cửa sổ Madrid `03:00–04:00`. Sau khi M02 xác minh số dòng và đăng ký Raw, M02 công bố dấu `_READY` dưới `/gomo/oozie/m07/ready/year=YYYY/month=MM/day=DD/hour=HH/` theo UTC. Dấu này trỏ đến phân vùng Flume theo giờ Madrid. Oozie chờ dấu UTC, còn workflow kiểm tra lại tệp Flume và catalog Hive trước khi xử lý. [Mô hình lịch và phụ thuộc dữ liệu của Oozie](https://oozie.apache.org/docs/5.2.1/CoordinatorFunctionalSpec.html).

M02 công bố dữ liệu theo giờ. M05 xử lý một giờ Raw đã đóng và ghi Clean theo ID workflow. M06.A và M06.B tổng hợp giờ đích cùng mọi giờ trong ngày đã được xác minh tại thời điểm chốt, theo cùng snapshot và phiên bản metadata Sensors. Giờ đến lệch thứ tự vẫn góp vào tổng của ngày khi đã được xác minh. CSV Traffic ghi giờ Madrid không kèm độ lệch UTC. Khi đổi giờ mùa hè, các bản ghi có cùng giờ địa phương tuân theo quy ước khóa và phân vùng của M05.

| Nút Oozie | Công việc |
|---|---|
| `prepare-window` và `window-ready` | Xác nhận cửa sổ Raw và quyết định dùng lại kết quả hoặc cập nhật Sensors. |
| `refresh-sensors` | Action Sqoop gốc nhập snapshot đã chọn từ MySQL khi snapshot còn thiếu hoặc có yêu cầu làm mới. Shell kiểm tra CSV và tập ID trước khi công bố. Khi snapshot đã tồn tại, bản nhập mới phải khớp bản đã công bố. |
| `plan-clean` và `clean-traffic` | Dùng logic M05 để kiểm tra snapshot, lập kế hoạch nối và sinh HiveQL. Action Hive2 gốc chạy HiveQL qua HiveServer2 trên Tez. |
| `verify-clean` và `choose-recovery` | Xác minh phân vùng đích bằng M05, công bố `_CLEAN_READY` và chốt các phiên bản Clean của ngày cùng ngữ cảnh khả dụng. Decision mở workflow con khi chế độ khôi phục được bật và đủ ngữ cảnh. |
| `recover` | Workflow con chạy Hive2 trên Tez để chuẩn bị lưới, Shell chạy PyTorch, rồi xác minh và công bố ORC M09. |
| `accept-recovery` và `record-recovery-error` | Đường OK xác minh báo cáo workflow con và marker `_RECOVERED_READY` của đúng lượt. Đường lỗi ghi nguyên nhân dự phòng. |
| `plan-analytics` và `analytics-fork` | Chốt lựa chọn theo ID workflow, dựng và xác minh ORC chung M06 trước Fork. Manifest ghi toàn bộ phạm vi giờ, phiên bản Clean, phiên bản khôi phục nếu có và lý do dùng riêng Clean từng giờ. |
| `hive-analytics` và `pig-analytics` | Action Hive2 gốc chạy M06.A. Action Pig gốc chạy script M06.B trên Tez và ghi kết quả vào vùng của workflow. |
| `analytics-join` và `verify-and-archive` | Sau khi cả hai nhánh xong, M08 kiểm tra và lưu 12 đầu ra cùng manifest đầu vào. |
| `recover-publication` | Nếu bước công bố báo lỗi, thử tiếp tục một lần với cùng ID workflow. Dùng lại kết quả đã xác minh và ghi biên nhận sau cùng. |
| `failed` | Kết thúc workflow với trạng thái `KILLED` và ghi ID workflow, nút lỗi, mã lỗi và thông báo lỗi vào Oozie. |

Nhật ký launcher nằm trong YARN. Mỗi workflow giữ phạm vi và các script sinh ra dưới `/gomo/oozie/m07/runs/<workflow_id>`. Oozie tải mã theo thư mục ứng dụng đã triển khai và dùng ShareLib tương ứng. Mật khẩu Sqoop được đọc từ tệp chỉ đọc trên nút GO-MO theo quy ước M03.

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u gomo -- bash M07/run.sh deploy --version <version> --reuse-sharelib
wsl -d GO-MO -u gomo -- bash M07/run.sh ready --date 2022-01-01
wsl -d GO-MO -u gomo -- bash M07/run.sh workflow --version v16-m07 --window year=2022/month=01/day=01/hour=03 --refresh-sensors --force
wsl -d GO-MO -u gomo -- bash M07/run.sh info <job-id>
```

Lệnh `deploy` dùng tên phiên bản mới khi mã thay đổi. Lệnh `ready` bổ sung dấu hoàn tất cho ngày đã nạp trước M07. Các lần chạy M02 sau tự ghi dấu sau khi kiểm tra. Chỉ định `--snapshot` để chọn snapshot khác và `--metadata-version` để chọn phiên bản metadata do M03 công bố. Mặc định dùng phiên bản M03 ghi trong `_DEFAULT`. Dùng `--refresh-sensors` để kiểm tra lại bản nhập Sqoop. Thêm `--force` nếu bộ giờ, snapshot và phiên bản metadata đã có biên nhận. Các tệp thuộc mỗi vòng chạy được phân biệt bằng ID do Oozie cấp.

`/gomo/oozie/m07/runs/<workflow_id>/_CLEAN_READY` ghi phiên bản Clean của giờ đích, snapshot, metadata và checksum tệp. Catalog theo ngày giữ các phiên bản Clean đã xác minh để các giờ sau chọn lại. Dùng `--failure clean-version` để kiểm thử workflow dừng ở `verify-clean` trước Decision.

Khôi phục mặc định tắt. Dùng `--enable-recovery --model-version <sha256>` cho workflow hoặc Coordinator. `--recovery-timeout` đặt ngân sách giây cho nhánh con, mặc định 600. Hạn tuyệt đối tính từ lúc Verify Clean chốt ngữ cảnh. Shell giới hạn theo thời gian còn lại và Hive2 dùng giới hạn truy vấn. Nếu tiến trình chờ tài nguyên quá hạn, kết quả vẫn bị từ chối tại cổng công bố. Với cửa sổ Raw, mốc chốt mặc định là cuối giờ đích theo Madrid và có thể chọn bằng `--recovery-cutoff "YYYY-MM-DD HH:MM:SS"`. M09 chỉ nhận các phân vùng đã công bố trước `as_of`.

Chạy lại trên dữ liệu lịch sử qua `--analytics-request <đường dẫn JSON trên HDFS>`. Với yêu cầu tự chạy M09, đặt `recovered: null` và thêm `target` gồm `start`, `end` và `cutoff` theo giờ Madrid. `clean` ghi toàn bộ phạm vi phân tích và có thể chọn `hours` từ từng marker. Có thể truyền marker Recovered đã công bố bằng trường `recovered` trong yêu cầu phát lại. [Định dạng manifest Clean/Recovered](../M06/README.md).

Manifest `analytics_input/meta/manifest.json` lưu `recovery_outcome` và `hour_selection` theo giờ. Các lý do gồm `recovery_disabled`, `insufficient_context`, `no_candidates`, `child_error`, `recovery_timeout`, `recovery_late` và `invalid_recovery_publication`. Sau khi chốt `analytics_selection.json`, lượt chạy lại cùng ID dùng lựa chọn đã chốt.

Gửi Coordinator bằng `M07/run.sh coordinator --version <version> --start <UTC> --end <UTC>`. Chọn mốc bắt đầu và kết thúc theo UTC, ở dạng `yyyy-MM-ddTHH:mmZ`. Mỗi Coordinator chạy một workflow tại một thời điểm. Một tick chờ dữ liệu thiếu tối đa 60 phút. Với lô Flume tới muộn hơn, dùng lệnh workflow theo đúng phân vùng Raw.

## Kiểm thử Fork, Join và chạy lại

Kịch bản nghiệm thu hiện tại dùng `tests/run_m07_coordination.sh` với ca thành công, dự phòng và dừng lỗi. Mỗi ca lưu trạng thái Oozie và manifest để kiểm tra thứ tự Plan Analytics, Fork, Join và M08. [Cách chạy và bằng chứng](../tests/runtime/m07_coordination_20261208/README.md)

### Kiểm thử lịch sử ở v6

```powershell
wsl -d GO-MO -u gomo -- bash -lc 'source M00/env.sh; PYTHONPATH=. python3 -B M07/check.py <job-id> --expect refresh'
wsl -d GO-MO -u gomo -- bash M07/run.sh workflow --version v6-clean --window year=2022/month=01/day=01/hour=03 --force --failure pig
wsl -d GO-MO -u gomo -- bash -lc 'source M00/env.sh; PYTHONPATH=. python3 -B M07/check.py <job-id-loi> --expect failure'
```

Chế độ thử `--failure pig` trỏ Pig vào đầu vào thử không tồn tại. Bộ kiểm tra yêu cầu hành động Pig báo lỗi và M08 chưa được gọi. Ca thành công kiểm tra thời gian thực thi hai nhánh có chồng nhau, rồi đối chiếu rằng công bố bắt đầu sau khi cả hai nhánh đã kết thúc.

Sau khi M08 công bố thành công, workflow ghi biên nhận theo cửa sổ Raw, snapshot, phiên bản metadata, cấu hình workflow và các phiên bản Clean đã chọn. Lượt trùng kết thúc sau bước kiểm tra cửa sổ và lưu tham chiếu tới biên nhận đã dùng. Khi dữ liệu hoặc cấu hình thay đổi, Oozie cấp ID mới và M07 chốt manifest mới. Sau lỗi có thể gửi workflow theo cùng `--window`, bỏ `--failure` và dùng `--force` để chạy lại cả M05.

### Phục hồi công bố ở v4

Oozie chuyển sang `recover-publication` khi `verify-and-archive` lỗi. Checkpoint `/gomo/oozie/m07/runs/<workflow_id>/publication.json` lưu checksum của Clean và hai đầu ra ngay trước khi chuyển thư mục Pig. Hành động phục hồi dùng cùng mã workflow và thực hiện phần còn thiếu.

| Điểm lỗi | Hành động phục hồi |
|---|---|
| Sau khi chuyển đầu ra Pig, trước khi lưu M08 | Dùng lại thư mục Pig đã công bố. M08 đối chiếu nguồn với checkpoint rồi tạo bản lưu. |
| Sau khi M08 công bố, trước khi ghi biên nhận | Đọc lại manifest và đối chiếu checksum của bản lưu đã có. Ghi biên nhận nếu chưa có. |
| Nguồn thay đổi, checksum bản lưu lệch hoặc Pig đã công bố thiếu checkpoint | Hành động phục hồi từ chối dữ liệu. Oozie thực hiện nhánh lỗi nếu lần thử này thất bại. |

Ca lỗi ở action phân tích Pig vẫn chuyển thẳng vào nhánh lỗi trước Join. Phục hồi tự động áp dụng cho lỗi tại bước công bố sau khi cả hai nhánh hoàn thành. Nhật ký YARN ghi vị trí lỗi, việc dùng lại Pig và việc tạo hoặc dùng lại bản lưu M08.

```powershell
wsl -d GO-MO -u gomo -- bash tests/run_m07_recovery.sh v4 year=2025/month=01/day=16/hour=00 sqoop_a176d07b17bf114a13dd62e3 after-pig
wsl -d GO-MO -u gomo -- bash tests/run_m07_recovery.sh v4 year=2025/month=01/day=15/hour=00 sqoop_a176d07b17bf114a13dd62e3 after-archive
wsl -d GO-MO -u gomo -- bash -lc 'PYTHONPATH=. python3 -B -m unittest discover -s tests -p test_publication_recovery.py -v'
```

Hai ca trên GO-MO kết thúc `SUCCEEDED` với cùng mã workflow ban đầu. Ca `after-pig` dùng lại Pig, tạo bản lưu gồm 10 đầu ra cho 100 dòng Clean và ghi biên nhận mới. Ca `after-archive` dùng lại Pig và bản lưu có đủ 10 đầu ra. Biên nhận cũ của cửa sổ này được giữ nguyên. Cả hai ca xác nhận M05 và hai nhánh phân tích chỉ chạy một lần. Ba bài kiểm thử riêng cũng xác nhận việc từ chối nguồn thay đổi, checksum bản lưu sai và đầu ra Pig thiếu checkpoint. [Ca sau Pig](../tests/runtime/recovery_20261208/after-pig.log) · [Ca sau M08](../tests/runtime/recovery_20261208/after-archive.log) · [Bài kiểm thử riêng](../tests/runtime/recovery_20261208/unit.log).

Coordinator `0000005-261207194249256-oozie-gomo-C` hiện dùng v4. App `v6-clean` đã được triển khai riêng cho lượt chạy thủ công. Bảng công khai `traffic_quality` dùng cấu trúc 12 cột của v4 và Hive đã biên dịch lại thành công câu ghi cũ. [Cập nhật v4](../tests/runtime/recovery_20261208/coordinator-update.log) · [Triển khai v6-clean](../tests/runtime/m03_m05_20261208/compat/m07-deploy.log) · [Kiểm tra tương thích Hive](../tests/runtime/m03_m05_20261208/compat/legacy-schema.log).

## Kết quả trên GO-MO

| Kiểm tra | Kết quả |
|---|---|
| Lịch thường trực | Coordinator `0000005-261207194249256-oozie-gomo-C` đã chạy từ 22:30 ngày 07/12/2026 đến mốc kết thúc 22:30 ngày 14/12/2026 theo giờ Việt Nam. Các tick đang chờ dữ liệu mới. [Trạng thái lịch](coordinator-result.log) |
| Kích hoạt từ lịch | Tick lịch sử 03:00 UTC chọn đúng giờ Madrid 03 ngày 01/01/2022 qua dấu `_READY`. Workflow kết thúc `SUCCEEDED` sau khi nhận ra cửa sổ đã có bản lưu. [Nhật ký lịch sử](historical-result.log) |
| Chạy đầy đủ với Sqoop | Oozie báo `SUCCEEDED`. Hai action Hive2 và Pig chồng thời gian thực thi. Sau khi hai action đều `OK`, Join mới chuyển sang M08. M08 đối chiếu 70.688 mẫu Clean và lưu đủ 10 đầu ra. [Nhật ký kiểm tra](success-result.log) · [Trạng thái action](succeeded-actions.json) |
| Lỗi trong nhánh Pig | Pig nhận đường dẫn thử thiếu, báo `ERROR` và workflow kết thúc `KILLED`. M08 chưa được gọi và không có bản lưu cho lượt lỗi. [Nhật ký kiểm tra](failure-result.log) · [Trạng thái action](killed-actions.json) |
| Chạy lại sau lỗi | Workflow v3 chạy lại cùng giờ 03 ngày 01/01/2022, dùng snapshot đã có và kết thúc `SUCCEEDED`. M08 kiểm tra và công bố 10 đầu ra dưới mã workflow mới. [Nhật ký chạy lại](recovery-result.log) |
