# M07 · Điều phối GO-MO bằng Apache Oozie

> V2 dùng bộ hẹn giờ systemd và biên nhận G08 cho Batch. Xem [phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md). Các lệnh chạy trên GO-MO bên dưới thuộc bản nền V1.

## Chạy lại nhiều giờ lịch sử

Thêm `--hourly-replay` khi gửi Coordinator để xử lý mỗi giờ đã đóng một lần. Lệnh tạo bản XML riêng theo checksum, giữ đường dẫn workflow đã triển khai, điều kiện `_READY`, thứ tự FIFO và giới hạn một workflow đồng thời. Lịch thường trực vẫn chạy mỗi 15 phút. Chọn khoảng UTC ngoài phạm vi lịch đang chạy. Ngày 08/01/2022, các tick 10:00, 11:00 và 12:00 UTC lần lượt đợi Raw lúc 10:00, 11:00 và 12:00 Madrid do lệch múi giờ một tiếng và chọn giờ đã đóng.

## Chọn chế độ khôi phục trên v17-m10

Giữ mặc định chỉ dùng Clean cho lịch thường trực. Với một giờ Raw đã sẵn sàng, chọn **một** trong hai lệnh sau trên GO-MO với tài khoản `gomo`. Biến `window` là phân vùng Madrid dạng `year=YYYY/month=MM/day=DD/hour=HH`. Không gửi trùng giờ do Coordinator đang phụ trách.

```bash
bash M07/run.sh workflow --version v17-m10 --window "$window"
bash M07/run.sh workflow --version v17-m10 --window "$window" @M07/recovery.args
```

[Cấu hình M09](recovery.args) bật `--enable-recovery`, chốt SHA-256 mô hình bằng `--model-version` và đặt `--recovery-timeout 720` giây. Hạn bao gồm cả thời gian chạy M10 trên đường Raw. Nếu chọn `--analytics-request` để phát lại Clean đã xác minh, dùng cùng tệp tham số. Đường phát lại không gọi M10.

Sau khi workflow thành công, chạy `bash M07/run.sh outcome "$job"` với mã workflow cha. Lệnh so khớp từng byte đầu vào M06 với `analytics_input.json` của M08, kiểm tra SHA-256 trong manifest, phiên bản và số ô khôi phục. Đọc `requested_model` để biết mô hình được yêu cầu và `model_version` để biết mô hình thực sự áp dụng. Nếu chỉ dùng Clean, xem `reason` và `hours` để phân biệt tắt chủ động, thiếu ngữ cảnh, lỗi hoặc quá hạn.

Chạy lại các ca nghiệm thu lần lượt trên GO-MO để tránh chiếm hết hạn mức ApplicationMaster của YARN. Cần dữ liệu Clean của [ca nghiệm thu M09](../M09/runtime/acceptance/request.json) và bản triển khai `v17-m10`.

```bash
out=tests/runtime/m07_$(date +%Y%m%d_%H%M%S)
mkdir -p "$out"
for mode in disabled success child-error timeout; do
  PYTHONPATH=. python3 -B tests/check_m07_coordination.py v17-m10 "$mode" "$out" || break
done
```

### Nghiệm thu ngày 15/12/2026 trên GO-MO

Cả bốn workflow cha dưới đây đều `SUCCEEDED`. Đầu vào M06 trùng từng byte với bản lưu M08 có SHA-256 tương ứng. Ba ca bật M09 phát lại cùng 384 khóa Clean trong các giờ 20–23 ngày 08/07/2024. Ca tắt dùng lại một workflow Raw đã hoàn tất để kiểm tra đường M10.

| Ca | Workflow | M06 và M08 |
| --- | --- | --- |
| [Tắt M09](../tests/runtime/p1_20261215/clean-report.json) | `0000001-261213130349346-oozie-gomo-W` | `clean_only`, `recovery_disabled`, 0 ô. [Kiểm tra M10](../tests/runtime/p1_20261215/clean.log) xác nhận marker và phiên bản Clean của chính lượt này. |
| [Bật M09](../tests/runtime/p1_20261215/success-report.json) | `0000000-261215200337964-oozie-gomo-W` | `applied`, 8 ô thuộc giờ 21 và 22. Mã khôi phục `0d352430a43fbd339452605f9c5d16dfec9a35766a326cad7531772bf5bfb252`. |
| [Quá hạn 1 giây](../tests/runtime/p1_20261215/timeout-report.json) | `0000002-261215200337964-oozie-gomo-W` | `clean_only`, `recovery_timeout`, 0 ô. |
| [Gây lỗi workflow con](../tests/runtime/p1_20261215/child-error-report.json) | `0000004-261215200337964-oozie-gomo-W` | `clean_only`, `child_error`, 0 ô. |

Khi thử đồng thời ba ca, các launcher chiếm hết hạn mức ApplicationMaster. Cụm tạm dùng 75% và [đã nạp lại mức 50%](../tests/runtime/p1_20261215/queue.log). [Trạng thái cuối](../tests/runtime/p1_20261215/stack-final.json) và [51 kiểm thử](../tests/runtime/p1_20261215/unit.log).

Coordinator đánh giá lịch mỗi 15 phút theo múi giờ Europe/Madrid. Tại mỗi mốc lịch, `coord:current(-1)` chọn giờ đã đóng gần nhất. Ví dụ, các mốc Madrid 04:00, 04:15, 04:30 và 04:45 cùng đến hạn với cửa sổ Madrid `03:00–04:00`. Sau khi M02 xác minh số dòng và đăng ký Raw, M02 công bố dấu `_READY` dưới `/gomo/oozie/m07/ready/year=YYYY/month=MM/day=DD/hour=HH/` theo UTC. Dấu này trỏ đến phân vùng Flume theo giờ Madrid. Oozie chờ dấu UTC, còn workflow kiểm tra lại tệp Flume và catalog Hive trước khi xử lý. [Mô hình lịch và phụ thuộc dữ liệu của Oozie](https://oozie.apache.org/docs/5.2.1/CoordinatorFunctionalSpec.html).

M02 công bố dữ liệu theo giờ. M05 xử lý một giờ Raw đã đóng và ghi Clean theo ID workflow. M06.A và M06.B tổng hợp giờ đích cùng mọi giờ trong ngày đã được xác minh tại thời điểm chốt, theo cùng snapshot và phiên bản metadata Sensors. Giờ đến lệch thứ tự vẫn góp vào tổng của ngày khi đã được xác minh. CSV Traffic ghi giờ Madrid không kèm độ lệch UTC. Khi đổi giờ mùa hè, các bản ghi có cùng giờ địa phương tuân theo quy ước khóa và phân vùng của M05.

| Nút Oozie | Công việc |
|---|---|
| `prepare-window` và `window-ready` | Xác nhận cửa sổ Raw và quyết định dùng lại kết quả hoặc cập nhật Sensors. |
| `refresh-sensors` | Action Sqoop gốc nhập snapshot đã chọn từ MySQL khi snapshot còn thiếu hoặc có yêu cầu làm mới. Shell kiểm tra CSV và tập ID trước khi công bố. Khi snapshot đã tồn tại, bản nhập mới phải khớp bản đã công bố. |
| `plan-clean` và `clean-traffic` | Dùng logic M05 để kiểm tra snapshot, lập kế hoạch nối và sinh HiveQL. Action Hive2 gốc chạy HiveQL qua HiveServer2 trên Tez. |
| `verify-clean` | Xác minh phân vùng đích bằng M05, công bố `_CLEAN_READY`, trả `cleanReady` và `cleanVersion`, chốt các phiên bản Clean của ngày cùng ngữ cảnh khả dụng. |
| `forecast-m10` | Shell Action chạy M10 với đúng marker vừa công bố và checkpoint đã khóa theo SHA-256. Trả `forecast_id` và `forecast_ready` cho Oozie. |
| `choose-recovery` | Sau dự báo, Decision mở workflow con khi chế độ khôi phục được bật và đủ ngữ cảnh. |
| `recover` | Workflow con chạy Hive2 trên Tez để chuẩn bị lưới, Shell chạy PyTorch, rồi xác minh và công bố ORC M09. |
| `accept-recovery` và `record-recovery-error` | Đường OK xác minh báo cáo workflow con và marker `_RECOVERED_READY` của đúng lượt. Đường lỗi ghi nguyên nhân dự phòng. |
| `plan-analytics` và `analytics-fork` | Chốt lựa chọn theo ID workflow, dựng và xác minh ORC chung M06 trước Fork. Manifest ghi toàn bộ phạm vi giờ, phiên bản Clean, phiên bản khôi phục nếu có và lý do dùng riêng Clean từng giờ. |
| `hive-analytics` và `pig-analytics` | Action Hive2 gốc chạy M06.A. Action Pig gốc chạy script M06.B trên Tez và ghi kết quả vào vùng của workflow. |
| `analytics-join` và `verify-and-archive` | Sau khi cả hai nhánh xong, M08 kiểm tra và lưu 12 đầu ra cùng manifest đầu vào. |
| `recover-publication` | Nếu bước công bố báo lỗi, thử tiếp tục một lần với cùng ID workflow. Dùng lại kết quả đã xác minh và ghi biên nhận sau cùng. |
| `failed` | Kết thúc workflow với trạng thái `KILLED` và ghi ID workflow, nút lỗi, mã lỗi và thông báo lỗi vào Oozie. |

Nhật ký launcher nằm trong YARN. Mỗi workflow giữ phạm vi và các script sinh ra dưới `/gomo/oozie/m07/runs/<workflow_id>`. Oozie tải mã theo thư mục ứng dụng đã triển khai và dùng ShareLib tương ứng. Mật khẩu Sqoop được đọc từ tệp chỉ đọc trên nút GO-MO theo quy ước M03.

## Lịch trên GO-MO sau khi chuyển ngày 12/12/2026

Coordinator `0000000-261212225442627-oozie-gomo-C` dùng `v17-m10`, có tick đầu lúc 22:30 ngày 12/12 và giữ mốc kết thúc 22:30 ngày 14/12/2026 theo giờ Việt Nam. Lịch dùng snapshot `sqoop_daa556f2647ede7977bd2b0c`, metadata mặc định, checkpoint `best_model.pt` đã khóa và tắt M09. Các tick chạy theo FIFO với `concurrency=1`. Cần giữ [cụm GO-MO](../M00/README.md) hoạt động để Oozie nhận dữ liệu đúng hạn.

Khi kiểm tra, lịch `v4` còn chờ các giờ ngày 08/12 và chưa có workflow nào đang chạy. Đã tạm dừng lịch này trước khi nộp lịch mới, rồi kết thúc hẳn sau khi Oozie khởi chạy workflow từ lịch mới. Trước khi chuyển (`tests/runtime/m07_cutover_20261212/before.json`) · Hai tick chờ cùng dấu (`tests/runtime/m07_cutover_20261212/waiting.json`) · Lịch cũ đã dừng (`tests/runtime/m07_cutover_20261212/retired.json`).

Kiểm tra lịch từ PowerShell. Khi cần gia hạn, thay đổi thời hạn của chính Coordinator đang chạy để tránh tạo lịch trùng. Giới hạn một workflow chỉ có hiệu lực trong từng Coordinator.

```powershell
wsl -d GO-MO -u gomo -- bash M07/run.sh info 0000000-261212225442627-oozie-gomo-C
```

### Nghiệm thu hai tick cùng giờ Raw

M02 và Flume (`tests/runtime/m07_cutover_20261212/ingest.log`) phát lại 17.672 dòng của 03:00 ngày 01/01/2022, đổi thời gian thành 15:00 ngày 12/12/2026 theo Madrid. Đây là dữ liệu thử. Phân vùng Raw này trước đó chưa có trên cụm. Sau khi Hive xác nhận số dòng, M02 ghi `_READY` cho 14:00 UTC. Hai tick 15:30 và 15:45 UTC đều đã ở trạng thái `WAITING` trước khi có dấu. Không gửi workflow thủ công.

Tick 1 (`tests/runtime/m07_cutover_20261212/tick-1.json`) tạo workflow `0000001-261212225442627-oozie-gomo-W`. Action `verify-clean` chuyển trực tiếp sang `forecast-m10`. Biên nhận dự báo (`tests/runtime/m07_cutover_20261212/forecast.json`) trỏ tới đúng Clean và marker M10 (`tests/runtime/m07_cutover_20261212/_FORECAST_READY`). Hive (`tests/runtime/m07_cutover_20261212/hive-by-horizon.tsv`) trả 4.439 cảm biến khác nhau cho từng mốc từ 16:00 đến 18:45 Madrid, tổng 53.268 dòng. Hai giờ trước giờ thử thiếu dữ liệu trong manifest (`tests/runtime/m07_cutover_20261212/manifest.json`). Phép thử chỉ đánh giá việc xử lý và công bố.

Hive và Pig cùng chạy lúc 23:05:21 giờ Việt Nam. Hive xong lúc 23:06:15, Pig xong lúc 23:06:35, sau đó M08 xác minh và lưu 6 đầu ra Hive và 6 đầu ra Pig (`tests/runtime/m07_cutover_20261212/archive-manifest.json`). Workflow đầu kết thúc lúc 23:10:27.

Tick 2 (`tests/runtime/m07_cutover_20261212/tick-2.json`) mở workflow `0000002-261212225442627-oozie-gomo-W` lúc 23:10:27. Bước `prepare-window` trả `skip=true`, rồi `window-ready` chuyển thẳng đến `done`. Kiểm tra hai tick (`tests/runtime/m07_cutover_20261212/pair.json`) xác nhận cả hai đều `SUCCEEDED`, chỉ có một lượt xử lý đầy đủ. Tick sau dùng lại đúng biên nhận, ID dự báo và bản lưu của tick đầu. Nhật ký kiểm tra (`tests/runtime/m07_cutover_20261212/tick-check.log`) · Trạng thái các lịch (`tests/runtime/m07_cutover_20261212/after.json`).

Để kiểm tra lại trên GO-MO, chạy từ gốc dự án trong WSL. [Phép kiểm tra hai tick](../tests/check_m07_ticks.py) chỉ đọc Oozie và HDFS. Với cặp khác, thay ID lịch và số thứ tự của tick xử lý đầu tiên.

```bash
source M00/env.sh
export PYTHONPATH="$PWD:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0"
/opt/gomo/recovery/current/bin/python -B tests/check_m07_ticks.py 0000000-261212225442627-oozie-gomo-C --first 1
```

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u gomo -- bash M07/run.sh deploy --version <version> --reuse-sharelib
wsl -d GO-MO -u gomo -- bash M07/run.sh ready --date 2022-01-01
wsl -d GO-MO -u gomo -- bash M07/run.sh workflow --version v17-m10 --window year=2022/month=01/day=01/hour=03 --forecast-checkpoint model_du_bao/best_model.pt
wsl -d GO-MO -u gomo -- bash M07/run.sh info <job-id>
```

Lệnh `deploy` dùng tên phiên bản mới khi mã thay đổi. Lệnh `ready` bổ sung dấu hoàn tất cho ngày đã nạp trước M07. Các lần chạy M02 sau tự ghi dấu sau khi kiểm tra. Chỉ định `--snapshot` để chọn snapshot khác và `--metadata-version` để chọn phiên bản metadata do M03 công bố. Mặc định dùng phiên bản M03 ghi trong `_DEFAULT`. Dùng `--refresh-sensors` để kiểm tra lại bản nhập Sqoop. Thêm `--force` nếu bộ giờ, snapshot và phiên bản metadata đã có biên nhận. Các tệp thuộc mỗi vòng chạy được phân biệt bằng ID do Oozie cấp.

`/gomo/oozie/m07/runs/<workflow_id>/_CLEAN_READY` ghi phiên bản Clean của giờ đích, snapshot, metadata và checksum tệp. Catalog theo ngày giữ các phiên bản Clean đã xác minh để các giờ sau chọn lại. Dùng `--failure clean-version` để kiểm thử workflow dừng ở `verify-clean` trước Decision.

Khôi phục mặc định tắt. Dùng `--enable-recovery --model-version <sha256>` cho workflow hoặc Coordinator. `--recovery-timeout` đặt ngân sách giây cho nhánh con, mặc định 600. Hạn tuyệt đối tính từ lúc Verify Clean chốt ngữ cảnh. Shell giới hạn theo thời gian còn lại và Hive2 dùng giới hạn truy vấn. Nếu tiến trình chờ tài nguyên quá hạn, kết quả vẫn bị từ chối tại cổng công bố. Với cửa sổ Raw, mốc chốt mặc định là cuối giờ đích theo Madrid và có thể chọn bằng `--recovery-cutoff "YYYY-MM-DD HH:MM:SS"`. M09 chỉ nhận các phân vùng đã công bố trước `as_of`.

Chạy lại trên dữ liệu lịch sử qua `--analytics-request <đường dẫn JSON trên HDFS>`. Với yêu cầu tự chạy M09, đặt `recovered: null` và thêm `target` gồm `start`, `end` và `cutoff` theo giờ Madrid. `clean` ghi toàn bộ phạm vi phân tích và có thể chọn `hours` từ từng marker. Có thể truyền marker Recovered đã công bố bằng trường `recovered` trong yêu cầu phát lại. [Định dạng manifest Clean/Recovered](../M06/README.md).

Manifest `analytics_input/meta/manifest.json` lưu `recovery_outcome` và `hour_selection` theo giờ. Các lý do gồm `recovery_disabled`, `insufficient_context`, `no_candidates`, `child_error`, `recovery_timeout`, `recovery_late` và `invalid_recovery_publication`. Sau khi chốt `analytics_selection.json`, lượt chạy lại cùng ID dùng lựa chọn đã chốt.

Gửi Coordinator bằng `M07/run.sh coordinator --version <version> --start <UTC> --end <UTC>`. Chọn mốc bắt đầu và kết thúc theo UTC, ở dạng `yyyy-MM-ddTHH:mmZ`. Mỗi Coordinator chạy một workflow tại một thời điểm. Một tick chờ dữ liệu thiếu tối đa 60 phút. Với lô Flume tới muộn hơn, dùng lệnh workflow theo đúng phân vùng Raw.

## M07.14 · Dự báo ngay sau Verify Clean

Phiên bản `v17-m10` chạy tuần tự `verify-clean → forecast-m10 → choose-recovery`. Nếu Verify Clean lỗi, M10 không được gọi. Nếu M10 lỗi, workflow đi tới `failed` và chưa mở nhánh phân tích. Giới hạn thời gian M09 vẫn tính từ lúc chốt ngữ cảnh tại Verify Clean, nên khi bật khôi phục cần tính cả thời gian chờ YARN và chạy M10. Phát lại qua `--analytics-request` không tạo Clean mới và đi thẳng qua `verify-replay`.

### Checkpoint và môi trường

Cả `workflow` và `coordinator` nhận `--forecast-checkpoint`. Mặc định dùng `model_du_bao/best_model.pt` ở gốc dự án. Khi nộp, [control.py](control.py) đưa tệp vào `/gomo/oozie/m07/checkpoints/<sha256>.pt`, đọc lại để kiểm tra và truyền `forecastCheckpointSha256`. Coordinator giữ nguyên mã này cho các tick của nó. Thay tệp trên máy sau khi nộp không đổi cấu hình của job đã nộp.

YARN chỉ tải checkpoint cho action dự báo, dưới tên `forecast.pt`. [step.sh](step.sh) dùng Python CPU của [M00](../M00/README.md) và cùng thư mục PyArrow với M11. Action yêu cầu 2.048 MiB và chạy PyTorch với một luồng. Nếu dựng GO-MO mới, sau khi cài môi trường CPU của M00, chạy trong Linux dưới tài khoản `gomo` để bổ sung PyArrow khi chưa có.

```bash
/opt/gomo/recovery/current/bin/python -m pip install --only-binary=:all: --no-deps \
  --target /var/lib/gomo/m10-test-deps/py310-arrow-25.0.0 pyarrow==25.0.0
```

### Tra cứu và kiểm tra công bố

[forecast.py](forecast.py) kiểm tra đường dẫn, ID workflow, phiên bản Clean và SHA-256 checkpoint rồi gọi [M10](../M10/batch.py). M10 xác minh ORC và vị trí phân vùng Hive trước khi ghi `_FORECAST_READY`. M07 lưu `forecast_id`, `forecast_ready`, nguồn Clean, checkpoint, mốc chốt, số dòng và tên bảng trong `/gomo/oozie/m07/runs/<workflow_id>/forecast.json`. Hai trường đầu có trong `data` của action Oozie. Trường `forecast` trong `analytics_plan.json` và biên nhận cuối cùng giữ cùng bản ghi.

Khi nộp lại cùng cấu hình và dữ liệu, M07 kiểm tra biên nhận, manifest và marker trước khi bỏ qua. Đổi checkpoint tạo khóa biên nhận khác. Dùng `--force` để tạo một lượt Clean mới. Muốn hoàn tất một phiên M10 bị gián đoạn sau khi ghi ORC, chạy lại M10 với đúng marker Clean và checkpoint cũ theo [hướng dẫn M10](../M10/README.md). Lệnh M10 độc lập chỉ hoàn tất phần dự báo.

Kiểm tra workflow đã hoàn thành từ gốc dự án trong Linux. Thay giá trị `job` bằng ID Oozie. Lệnh cuối kiểm tra mô hình chuẩn 4.439 cảm biến và 12 chân trời.

```bash
source M00/env.sh
export PYTHONPATH="$PWD:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0"
job='<workflow_id>'
hdfs dfs -cat "/gomo/oozie/m07/runs/$job/forecast.json"
python3 -B M07/check.py "$job" --expect success
/opt/gomo/recovery/current/bin/python -B tests/check_m07_forecast.py "$job" \
  --evidence "tests/runtime/m07_m10/$job"
```

Thêm `--test-retry` cho [phép thử trên cụm](../tests/check_m07_forecast.py) để gây lỗi truy vấn Hive ở vùng nghiệm thu riêng rồi kiểm tra việc dùng lại ORC. Thử nghiệm này giữ lại database và dữ liệu dưới `/gomo/m07_checks/m0714_…`.

### Kết quả M07.14 ngày 12/12/2026 trên GO-MO

Workflow `0000000-261212211159306-oozie-gomo-W` chạy giờ 03 ngày 01/01/2022 theo Madrid, tắt M09. Oozie ghi nhận 62 giây cho `forecast-m10`, gồm cả thời gian launcher. Mốc chốt là 03:45. Hive trả 53.268 dòng, mỗi mốc từ 04:00 tới 06:45 có 4.439 ID khác nhau. Catalog có giờ 02 và 03, thiếu giờ 01. M10 che các ô thiếu và dùng được 35.128 trên 53.268 ô cảm biến × thời điểm, với 4.391 cảm biến có quan sát. Phép thử đánh giá quy trình công bố và tính toàn vẹn dữ liệu. Độ chính xác dự báo cần đối chiếu với số đo tương lai.

Trong vùng thử riêng, truy vấn tới bảng không tồn tại khiến Hive lỗi sau khi ghi ORC. Lần đầu chưa có marker. Lần chạy lại giữ nguyên ID tệp ORC trên HDFS và `forecast_id`, không suy luận lần hai, đăng ký Hive và hoàn tất marker. Các tệp bằng chứng trên máy GO-MO gồm [kết quả kiểm tra](../tests/runtime/m07_m10/acceptance.json), [biên nhận M10](../tests/runtime/m07_m10/forecast.json), [manifest](../tests/runtime/m07_m10/manifest.json) và [số liệu từng chân trời](../tests/runtime/m07_m10/hive-by-horizon.tsv).

[Workflow chính](../tests/runtime/m07_m10/actions.json) kết thúc `SUCCEEDED`. [Kiểm tra biên nhận](../tests/runtime/m07_m10/workflow-check.log) xác nhận dữ liệu action trùng với biên nhận M07 và M08 đã lưu đủ 12 đầu ra Hive/Pig. Tick lịch sử riêng `0000001-261212211159306-oozie-gomo-C` tạo workflow `0000002-261212211159306-oozie-gomo-W`, [dùng lại cùng dự báo](../tests/runtime/m07_m10/coordinator-receipt.json) và không chạy lại M05 hay M10. Phép thử lịch sử này diễn ra trước khi chuyển lịch chung.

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

Hai ca trên GO-MO kết thúc `SUCCEEDED` với cùng mã workflow ban đầu. Ca `after-pig` dùng lại Pig, tạo bản lưu gồm 10 đầu ra cho 100 dòng Clean và ghi biên nhận mới. Ca `after-archive` dùng lại Pig và bản lưu có đủ 10 đầu ra. Biên nhận cũ của cửa sổ này được giữ nguyên. Cả hai ca xác nhận M05 và hai nhánh phân tích chỉ chạy một lần. Ba bài kiểm thử riêng cũng xác nhận việc từ chối nguồn thay đổi, checksum bản lưu sai và đầu ra Pig thiếu checkpoint. Ca sau Pig (`tests/runtime/recovery_20261208/after-pig.log`) · Ca sau M08 (`tests/runtime/recovery_20261208/after-archive.log`) · Bài kiểm thử riêng (`tests/runtime/recovery_20261208/unit.log`).

Coordinator `0000005-261207194249256-oozie-gomo-C` từng dùng v4. App `v6-clean` đã được triển khai riêng cho lượt chạy thủ công. Bảng công khai `traffic_quality` dùng cấu trúc 12 cột của v4 và Hive đã biên dịch lại thành công câu ghi cũ. Cập nhật v4 (`tests/runtime/recovery_20261208/coordinator-update.log`) · Triển khai v6-clean (`tests/runtime/m03_m05_20261208/compat/m07-deploy.log`) · Kiểm tra tương thích Hive (`tests/runtime/m03_m05_20261208/compat/legacy-schema.log`).

## Kết quả trên GO-MO

| Kiểm tra | Kết quả |
|---|---|
| Lịch cũ | Coordinator `0000005-261207194249256-oozie-gomo-C` bắt đầu ngày 07/12 và đã dừng ngày 12/12/2026 khi chuyển sang `v17-m10`. [Trạng thái ban đầu](coordinator-result.log) |
| Kích hoạt từ lịch | Tick lịch sử 03:00 UTC chọn đúng giờ Madrid 03 ngày 01/01/2022 qua dấu `_READY`. Workflow kết thúc `SUCCEEDED` sau khi nhận ra cửa sổ đã có bản lưu. [Nhật ký lịch sử](historical-result.log) |
| Chạy đầy đủ với Sqoop | Oozie báo `SUCCEEDED`. Hai action Hive2 và Pig chồng thời gian thực thi. Sau khi hai action đều `OK`, Join mới chuyển sang M08. M08 đối chiếu 70.688 mẫu Clean và lưu đủ 10 đầu ra. [Nhật ký kiểm tra](success-result.log) · [Trạng thái action](succeeded-actions.json) |
| Lỗi trong nhánh Pig | Pig nhận đường dẫn thử thiếu, báo `ERROR` và workflow kết thúc `KILLED`. M08 chưa được gọi và không có bản lưu cho lượt lỗi. [Nhật ký kiểm tra](failure-result.log) · [Trạng thái action](killed-actions.json) |
| Chạy lại sau lỗi | Workflow v3 chạy lại cùng giờ 03 ngày 01/01/2022, dùng snapshot đã có và kết thúc `SUCCEEDED`. M08 kiểm tra và công bố 10 đầu ra dưới mã workflow mới. [Nhật ký chạy lại](recovery-result.log) |
