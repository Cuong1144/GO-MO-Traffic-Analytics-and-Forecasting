# P6 · Diễn tập chuyển tuyến và quay lại

**Laptop từ 20/12/2026.** Dùng [bộ nghiệm thu rút gọn](DE_XUAT_T06_LAPTOP.md) và `python -B -m lambda2.p8.laptop`. Các lượt 24 giờ phía dưới là lịch sử và hướng dẫn cho môi trường luôn bật. Phiên p6f đã dừng theo yêu cầu.

[Nghiệm thu 7 hạng mục ngoài T06](NGHIEM_THU_NGOAI_T06.md) · [Bằng chứng p6d và p6di](../../tests/runtime/lambda2_a18/p6d/non-t06.json). Kiểm tra lại từ PowerShell bằng `python -B -m lambda2.p6.accept`. Kết quả giới hạn ở bản sao và không chuyển quyền phục vụ.

[Kế hoạch 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md) · [Biên bản P6](NGHIEM_THU.md) · [T06 p6c và kết quả tối ưu T07](T07.md)

**Phạm vi** — Chỉ dùng WSL `GO-MO-P0` ở `tests/runtime/lambda2_a18/clone`, mã V1 đóng băng, nguồn Raw P2, hợp đồng P3 và mô hình P4. WSL gốc GO-MO và bản sao dùng chung máy, cổng và tài nguyên. Không bật hai cụm cùng lúc. Khi GO-MO đang phục vụ, hoãn mở bản sao trên máy này.

## Đọc kết quả đang chạy

Đợt `p6` giữ bằng chứng ban đầu, gồm khoảng trống 274,30 giây. Đợt `p6b` dừng sau 15 phút khi WSL tắt. Đợt `p6c` đo lại T06 từ đầu và so bộ đọc thử 28770 với 18767. Không nối số phút các lượt. [retry.sh](retry.sh) kiểm tra PID V1, lag và trạng thái trước khi chạy. Kết quả chuyển tuyến và hiệu năng của p6 vẫn có hiệu lực với API đối chứng.

Trong PowerShell tại gốc dự án, các lệnh sau chỉ đọc tệp trên Windows, không khởi động WSL.

```powershell
python -B -m lambda2.p6.review
$out = 'tests/runtime/lambda2_a18/p6c'
Get-Content "$out/live.jsonl" -Tail 1 | ConvertFrom-Json
Get-Content "$out/progress.json" -Raw | ConvertFrom-Json
Get-Content "$out/watch.jsonl" -Tail 3
Get-ChildItem "$out/*audit.json","$out/interrupted.json","$out/live.json" -ErrorAction SilentlyContinue
```

- [traffic.py](traffic.py) đọc journal P2 theo phút, dùng khóa cảm biến, loại bản gửi lại và so dữ liệu trước khi ghi. Mỗi lượt có SQLite mới ở `/var/lib/gomo/v2/p6`. Dữ liệu 1× lặp tám chu kỳ nguồn ba giờ, dịch thời gian sự kiện thêm 180 phút mỗi vòng và tính lại mã sự kiện. Chu kỳ đầu giữ nguyên bản ghi. G03 V1, vòng đệm W1 V2, G04, G05 và G06 dùng đủ 4.439 ID. Chạy nối tiếp trên một máy, không dùng các nhóm Kafka V1 để phát. `positions` là số bản ghi đã đọc theo partition của bản sao Raw, không phải offset commit Kafka mới.
- `live.jsonl` có một dòng cho mỗi phút xử lý xong. Chỉ số `i` bắt đầu từ 0. `w1_s` đo từ đủ mẫu Clean đến khi ghi xong outbox W1. `from_raw_s` tính cả giải mã và làm sạch. `from_boundary_s` tính cả trễ so với lịch phát. `g06_s` đo từ khi W2 sẵn sàng cho G05 tới khi G06 công bố SQLite. `quarter_end_s` tính từ lịch phát phút cuối của mốc. Thời gian này không bao gồm truyền mạng Kafka và công bố MySQL. Các nhánh Kafka, MySQL và HDFS có phép kiểm riêng trong [workers.sh](workers.sh).
- [watch.py](watch.py) kiểm tra thành viên Kafka, offset, checksum phút và dự báo của V1. [monitor.py](monitor.py) lấy thêm mẫu M17, bộ nhớ, CPU, I/O và trạng thái DB mỗi khoảng 30 giây. `progress.json` là mẫu mới nhất. `resources.jsonl` lưu lịch sử. Khi đủ 1.440 phút và thời gian đơn điệu 86.400 giây, tiến trình phát ghi `live.json`. Nếu tiến trình phát dừng sớm trong lúc monitor còn hoạt động, monitor ghi `interrupted.json`. Nếu cả WSL tắt giữa chừng, thiếu kết quả cuối cũng được coi là chưa đạt.
- [audit.py](audit.py) đọc lại các điều kiện. Monitor yêu cầu kết thúc giám sát rồi gọi kiểm toán để ghi `07-audit.json`. Không suy ra PASS từ việc dịch vụ dừng hoặc chỉ từ `live.json`. Trạng thái HOLD giữ nguyên V1. Không có lệnh tự động chuyển P7.
- [proxy.py](proxy.py) chỉ lắng nghe loopback 28767 trong lúc diễn tập. `/` và `/api/status` dùng M11 ở 8767 hoặc 18767. `/trial/api/status` dùng hai kho đang nhận dữ liệu qua 28768 và 28769. Các cổng 28767–28769 đóng sau kiểm thử. Từng yêu cầu giữ thế hệ đã nhận cho tới khi trả xong. Điểm chuyển gồm snapshot, checkpoint, khóa phút, vị trí nguồn, tổng tích lũy và mã băm mọi điểm dự báo. Hai bên phải khớp mới cho đổi nguồn.
- [switch.py](switch.py) tạo hai kho riêng từ 176 phút đầu. Một kho nhận dữ liệu hàng phút, một kho dựng lại từng ID từ W1. Bốn phút và phiên dự báo cuối chỉ đến bên V2 trước. Khi yêu cầu quay lại, bên V1 phải bù phút và cả phiên dự báo. [faults.py](faults.py) mô phỏng mất điểm kết nối bằng cổng đóng trên loopback. Hàng đợi giới hạn ba lô mỗi đích. Sau phục hồi đọc ngược từ MySQL `gomo_p6.w1` và HDFS `/gomo/v2/p6/w1`.
- [bench.py](bench.py) đo chi phí tác vụ xem, đối chiếu trực tiếp và Batch. [profile.py](profile.py) phát cùng truy vấn xen kẽ hai backend, đo riêng renderer và từng truy vấn chỉ đọc. Không sửa cấu hình V1.

## Đọc bù dữ liệu thử còn tồn

[catchup.py](catchup.py) nhận dạng chính xác hai luồng thử của P2 bằng cách đọc Kafka không commit. Nó kiểm tra bản phát hành a4, tuổi bản tin, checkpoint cục bộ và cả ba partition. Đợt đầu chạy `bash lambda2/p6/run.sh catchup` rồi `bash lambda2/p6/run.sh catchup apply`. G05 đọc tất cả partition với `--once`, G08 chạy một lượt, mỗi bên commit sau khi lưu cục bộ. Chỉ các bản ghi P2 đã nhận dạng mới được bù theo quy trình này. Không dùng cho luồng khác. Đây là việc riêng với nhóm V2 cũ, độc lập với trục 4.439 ID của P6.

## Lặp lại từ đầu

Chỉ chạy sau khi kết thúc lượt trước, xác nhận `wsl.exe -l -v` cho thấy GO-MO tắt và các cổng trống. Thư mục đầu vào phải còn đủ bằng chứng P0–P5, bản P1 a4 và wheel P2. Chọn tên đợt mới dạng p6 với thêm 1–9 chữ thường, chữ số hoặc dấu gạch dưới. Ví dụ PowerShell tại gốc dự án trên Windows.

```powershell
$run = 'p6_trial01'
$out = "tests/runtime/lambda2_a18/$run"
New-Item -ItemType Directory -Path $out -ErrorAction Stop
python -B -m unittest lambda2.test_phases 2>&1 | Tee-Object -FilePath "$out/regression-windows.log"
if ($LASTEXITCODE) { throw 'Kiểm thử nền chưa đạt' }
wsl.exe -d GO-MO-P0 -u root
```

Trong Bash root, ở gốc dự án trong bản sao, kiểm tra đúng distro, chạy cụm V1 đã phục hồi và giữ phiên WSL trong suốt phép đo.

```bash
set -eu
test "$WSL_DISTRO_NAME" = GO-MO-P0
export P6_RUN=p6_trial01
base=tests/runtime/lambda2_a18
(cd "$base/v1" && bash M00/stack.sh start) > "$base/$P6_RUN/start.json" 2> "$base/$P6_RUN/start.log"
bash lambda2/p6/drill.sh
```

[drill.sh](drill.sh) tập hợp các bước cho lần chạy mới. Đợt p6 đầu được chạy từng lệnh để kiểm tra từng bước, monitor tài nguyên bật sau khi bắt đầu ghi mẫu 1×. Tên topic của các bài ngắt worker có tiền tố `gomo.v2.p3_p6.` và `gomo.v2.p4_p6.`. Không tái dùng tên đợt, không đặt lại offset, không xóa dữ liệu hoặc ghi đè kho cũ.

## Dừng thử và quay lui

Quyền phục vụ chính luôn ở V1. Khi cần dừng thử trước hạn, tạo tệp `stop` trong đúng thư mục bằng chứng của lượt P6. Trình phát kiểm tra trước phút tiếp theo, monitor ghi nhận phiên thiếu và dừng quan sát. Xác minh không còn tiến trình đang tạo dữ liệu trước khi đóng bản sao. Trong GO-MO-P0, kiểm tra `systemctl list-units 'gomo-v2-*'`. Dừng riêng API P2 bằng `bash lambda2/p2/api.sh stop` và M17 thử bằng `systemctl stop gomo-v2-p6-m17` khi đúng là dịch vụ do lượt này khởi động. Giữ DB, marker và log. Không dùng lệnh dừng toàn WSL hoặc dừng dịch vụ trên GO-MO gốc.
