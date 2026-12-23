# P2 · Raw, Sensors và kho phục vụ M11

[Biên bản nghiệm thu](NGHIEM_THU.md) · [Chuẩn bị bản sao P0 và P1](../README.md)

Mã thử này gắn với đợt `lambda2_a18`, bản cài P1 `a4`, WSL `GO-MO-P0` và thư mục V1 đóng băng. Hạ tầng dùng chung cổng với GO-MO. Trước khi mở bản sao, kiểm tra GO-MO gốc đã tắt và cổng trống. Nếu GO-MO đang hoạt động, giữ nguyên trạng thái và hoãn chạy thử trên máy này. Không đăng ký lại ổ đã có, không dùng script dừng toàn cụm để quay lui.

## Dữ liệu và giới hạn

- G01 của a4 đọc topic `gomo.v2.traffic.raw` với nhóm riêng và ghi `/gomo/v2/raw`. Phép phát lại lịch sử giữ offset gốc qua M16, ghi riêng vào `/gomo/v2/p2/raw`. Các phép so Kafka dùng gán phân vùng thủ công, không commit. G01 V1 giữ nhiệm vụ bàn giao.
- M03 tạo snapshot theo SHA-256 ở `/gomo/v2/p2/sensors`. Hàm `read(version)` kiểm tra mã nội dung. Khi mở W3, dùng giá trị trả về từ `pin(db,stream,origin,version)` cho mọi lần đọc của cửa sổ đó. Khóa thời gian tính theo UTC. Khoảng hiệu lực theo quy ước [đầu, cuối), lịch theo Europe/Madrid. Không tự suy diễn lịch khi nguồn thiếu thông tin.
- Trình nhập dùng SQLite Backup API, kiểm tra mốc P0, ghép lịch sử HDFS, đọc bù G03 V2 và lấy lại ảnh SQLite nếu V1 tiến mốc. Marker mới được ghép ở lần chốt cuối. Marker mất hoặc đổi, sai checksum, xung đột nguồn và sai khác khi đọc ngược MySQL đều chặn công bố. Dữ liệu phát sinh sau mốc thuộc lần nhập kế tiếp. Tác vụ `history.enrich` đọc M08 trong lúc nhập, không gọi từ HTTP.
- Mỗi lần nạp tạo một phiên hoàn chỉnh, giữ phiên cũ. Chạy một trình nhập, ghi theo lô 1.500 dòng và hạ ưu tiên CPU, I/O. Cần kiểm tra dung lượng trước khi lặp lại. Mật khẩu chỉ ở `/var/lib/gomo/v2/p2/*.secret` trong bản sao. Không chia sẻ ảnh đĩa, tệp bí mật hay SQLite. API dùng tài khoản chỉ đọc và hạ quyền xuống gomo.
- M11 V2 đọc từ view MySQL hoặc bản SQLite cùng mốc. Dữ liệu bổ sung có thứ tự riêng để bảo toàn lựa chọn mặc định V1. M13 và M17 đọc tệp V2 đang cập nhật. Cấu hình hỗn hợp khác phiên trả 503. Sau lần nhập mới, khởi động lại riêng API thử trước khi dùng SQLite. Không mở đồng thời M11 a4 và API P2 trên 18767.

## Chạy lại trên bản sao đã chuẩn bị

Dùng PowerShell từ thư mục dự án. Giữ một phiên GO-MO-P0 trong thời gian thử. Xác nhận hạ tầng bản sao sẵn sàng, P1 chưa bật chế độ nào và dữ liệu thử còn trong thời hạn Kafka. Không reset offset nếu hết hạn. Để giữ nguyên bằng chứng, tạo bộ hồ sơ mới trước khi chạy. Các lệnh bên dưới dành cho một lượt mới, dừng ở bước đầu tiên có lỗi.

```powershell
$base = 'tests/runtime/lambda2_a18'
$out = "$base/p2"
if (Test-Path "$out/watch.jsonl") {
    if (!(Test-Path "$out/06-audit.json")) { throw 'Kiểm tra lượt còn dang dở' }
    Rename-Item -LiteralPath $out -NewName ("p2-" + (Get-Date -Format yyyyMMdd-HHmmss))
}
New-Item -ItemType Directory -Force -Path $out
python -m pip download --only-binary=:all: --no-deps --require-hashes -r lambda2/p2/requirements.lock -d $out
function Invoke-P2Clone {
    wsl.exe -d GO-MO-P0 -u root -- bash @args
    if ($LASTEXITCODE) { throw "GO-MO-P0 $args" }
}
$stack = '/opt/gomo-v2/a4/lambda2/run.sh'
$p2 = 'lambda2/p2/run.sh'
Invoke-P2Clone -c 'set -e; test "$WSL_DISTRO_NAME" = GO-MO-P0; cd tests/runtime/lambda2_a18/v1; bash M00/stack.sh start > ../p2/start.json'
```

Trong cửa sổ PowerShell thứ hai, bắt đầu theo dõi V1 trước khi thử V2. Đợi xuất hiện `before.json` và mẫu đầu tiên trong `watch.jsonl`.

```powershell
wsl.exe -d GO-MO-P0 -u root -- bash lambda2/p2/run.sh watch
```

Trở về cửa sổ thứ nhất. Lệnh `sync --probe` chỉ phát mô phỏng vào topic thử. Kiểm tra kết quả PASS của từng bước.

```powershell
Invoke-P2Clone $stack start recovery
Invoke-P2Clone $p2 raw
Invoke-P2Clone $p2 catalog
Invoke-P2Clone $p2 schema
Invoke-P2Clone $p2 sync --probe
Invoke-P2Clone lambda2/p2/api.sh start
Invoke-P2Clone $p2 verify
Invoke-P2Clone $p2 test
```

Để kiểm tra chuyển phiên, giữ API ở MySQL, lưu riêng hai tệp 04-sync và 05-api của phiên trước, chạy lại `sync --probe`. Khi bắt đầu nạp MySQL, ở cửa sổ khác chạy `wsl.exe -d GO-MO-P0 -u root -- bash lambda2/p2/run.sh publication`. Sau khi cả hai hoàn thành, chạy `api.sh stop`, `api.sh start` và `verify` như trên. Lệnh `Invoke-P2Clone $p2 serve mysql sqlite mysql` đổi bộ đọc theo thứ tự số đo, dự báo, so sánh giờ. Lệnh verify tạm thay đổi cấu hình để thử 503, sau đó khôi phục cấu hình trước kiểm tra.

```powershell
Invoke-P2Clone lambda2/p2/api.sh stop
Invoke-P2Clone $stack start live
Invoke-P2Clone $p2 broker
Invoke-P2Clone $stack stop live
Invoke-P2Clone $stack stop recovery
Start-Sleep -Seconds 4
New-Item -ItemType File -Path "$out/finish"
# Chờ lệnh watch kết thúc thành công ở cửa sổ thứ hai.
Invoke-P2Clone $p2 audit
```

## Quay lui

Dừng riêng API P2 bằng `Invoke-P2Clone lambda2/p2/api.sh stop` và dừng các chế độ V2 vừa mở. Nếu ngắt lệnh nhập trước khi công bố, phiên đang nạp không xuất hiện trong view. Giữ DB, nhật ký, checkpoint và offset để điều tra. Kiểm tra V1 ở 8767 và kết quả audit trước khi thu hồi môi trường tạm. Các đường dẫn bằng chứng trong biên bản ứng với đợt gốc, nếu đã đổi tên thư mục hãy tra theo tên lưu trữ.
