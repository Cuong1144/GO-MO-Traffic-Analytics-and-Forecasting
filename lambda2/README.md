# GO-MO Lambda 2.0 · P0 đến P6

> Tài liệu diễn tập trên P0 trước đây. Máy GO-MO-P0 đã được gỡ. Xem [kiến trúc hiện hành](../PHAN_RA_KIEN_TRUC_GO_MO.md) và [lệnh khởi động V2](../V2_CA_NHAN.md). Các lệnh P0 dưới đây chỉ dùng để tra cứu lịch sử.

[Hướng dẫn diễn tập P6](p6/README.md) · [Nghiệm thu từng bước và điều kiện giữ V1](p6/NGHIEM_THU.md)

[Hướng dẫn P5](p5/README.md) · [Nghiệm thu G08, Clean, Hive và M07](p5/NGHIEM_THU.md)

[Hướng dẫn P4](p4/README.md) · [Nghiệm thu dự báo và lưu trữ độc lập](p4/NGHIEM_THU.md)

[Hướng dẫn P3](p3/README.md) · [Nghiệm thu W1 và W2](p3/NGHIEM_THU.md)

[Hướng dẫn P2](p2/README.md) · [Nghiệm thu P2 trên bản sao](p2/NGHIEM_THU.md)

[Biên bản và bằng chứng đợt A](NGHIEM_THU.md) · Bản thử đã cài là a4 trên GO-MO-P0. Các ví dụ r1 bên dưới dành cho bản cài mới. Không đăng ký lại distro đã tồn tại.

Mục tiêu đợt A trong [kế hoạch](../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md) là kiểm tra khả năng phục hồi và vòng đời ở vùng thử. V1 chính vẫn dùng M00/stack.ps1. Không áp dụng lệnh dừng cả cụm để quay lại.

## P0 · Sao lưu và phục hồi

- Từ PowerShell tại gốc dự án, chạy `python lambda2/cold.py TEN_DOT` khi GO-MO **đã tắt**. Chương trình từ chối chụp nguội khi V1 đang chạy. Chọn tên mới, chỉ dùng chữ thường ASCII, số, gạch dưới và gạch nối. Cần không gian cho hai bản VHDX cộng thêm 8 GiB dự phòng.
- Thư mục riêng `tests/runtime/TEN_DOT/` được giới hạn quyền trên Windows. `v1/` lưu mã và checkpoint thực tế theo danh sách tệp Git gồm cả tệp chưa theo dõi thuộc M00–M17, tests và model_du_bao. CSV nguồn lớn ngoài các thư mục này cần được giữ riêng. `cold.json` chỉ xuất hiện sau khi SHA-256 ổ gốc, bản clone và luồng giải nén khớp. Ảnh đĩa chứa bí mật, Kafka, Derby, HDFS và MySQL. Không đưa các tệp này lên Git hoặc công khai. Cần bản sao được bảo vệ trên **thiết bị vật lý khác** và xác minh lại SHA-256.
- Chỉ đăng ký `clone/ext4.vhdx` dưới tên WSL `GO-MO-P0` khi tên chưa dùng, GO-MO vẫn tắt và cổng hạ tầng trống. Dùng `wsl.exe --import-in-place GO-MO-P0 ĐƯỜNG_DẪN_TUYỆT_ĐỐI_VHDX_CLONE`. Không đăng ký ổ gốc. Khi cần phục hồi mới, giải nén cold.vhdx.gz ra đường dẫn mới, kiểm tra SHA-256 với cold.json trước khi nhập. Giữ một phiên WSL của bản sao trong suốt thử nghiệm. Hai distro dùng chung cổng hạ tầng, tránh chạy cùng lúc.
- Đặt `$run = 'TEN_DOT'` rồi thực hiện các lệnh bên dưới. Mỗi lần restore cần tên thư mục mới. `restore` chạy trước khi mở worker. Nó lập danh mục dịch vụ trên bản phục hồi, sao lưu SQLite qua Backup API, kiểm tra phiên lịch sử ngày 15/12, kết xuất MySQL nhất quán, lập danh mục HDFS và lịch Oozie. Các tệp HDFS nằm trong ảnh đĩa. `start` chỉ mở **V1 phục hồi**, cần hồ sơ restore đạt. Các lệnh đo phát vào broker của bản sao đã kiểm tra PID. Không chạy các lệnh này trên GO-MO chính.

```powershell
wsl.exe -d GO-MO-P0 -u root -- bash lambda2/drill.sh $run restore p0
wsl.exe -d GO-MO-P0 -u root -- bash lambda2/drill.sh $run unit
wsl.exe -d GO-MO-P0 -u root -- bash lambda2/drill.sh $run start p0
foreach ($load in 'sim','csv','batch') {
  wsl.exe -d GO-MO-P0 -u root -- bash lambda2/drill.sh $run $load
  if ($LASTEXITCODE) { throw $load }
}
```

Mỗi phép đo dùng stream mới. CSV lấy từ hồ sơ thử 02/01/2022, có bước 15 phút. Mô phỏng dùng 120 ID × 32 phút, không ép chốt phút cuối. Tải Batch chạy đồng thời chuẩn bị Clean và suy luận M10 trên 4.439 ID, không phát kết quả. ACK tính đến callback của producer, độ trễ cửa sổ tính từ bản tin đầu và từ lúc worker mở cửa sổ. Tốc độ đọc tính từ lúc bắt đầu gửi tới lần quan sát hết lag Raw đầu tiên. CPU, RAM và I/O đo trong WSL, không quy riêng cho một tiến trình. Kiểm tra n trước khi so P95/P99. Không suy rộng thành hiệu năng 24 giờ hoặc dữ liệu cảm biến trực tiếp.

## P1 · Quản lý vùng thử

```powershell
python -B -m unittest -v lambda2.test_phases
wsl.exe -d GO-MO-P0 -u root -- bash lambda2/drill.sh $run install r1
wsl.exe -d GO-MO-P0 -u root -- bash lambda2/drill.sh $run check r1
```

Lệnh check dùng V1 phục hồi đang sẵn sàng và V2 chưa bật chế độ nào. Lệnh tự gọi init, phát lại mô phỏng V2, thăm dò V1, chạy G08, thử khởi động lại và dừng từng chế độ. Mỗi lượt có thư mục check riêng. Trong GO-MO-P0 chạy `python3 -B lambda2/audit.py ĐƯỜNG_DẪN_THƯ_MỤC_CHECK` để đối chiếu log broker với watch.json. Nếu lỗi, xem watch.json và tệp log theo bước trước khi thử lại. Không xoá dữ liệu hay reset offset để làm sạch kết quả. Dùng tên release mới cho mỗi lần cài mã đã sửa. Bản cài ở `/opt/gomo-v2/<release>` có manifest SHA-256. Phải dừng các chế độ cũ trước khi đổi release.

| Chế độ | Phạm vi P1 |
|---|---|
| view | M11 đọc SQLite riêng ở 18767, không yêu cầu Kafka, HDFS hoặc Hive để xem |
| live | M11, M17, G01 lưu Raw riêng, G02–G04 |
| forecast | M11, M17, G02, G04, G05–G07. Trạng thái phục vụ dự báo tách khỏi đăng ký Hive |
| batch | M17 và timer G08 mỗi giờ, có thể gọi tick chủ động |
| recovery | M17 và G02–G04 để phát lại mô phỏng, không cần G01 hoặc M11 |
| full | Hợp các chế độ, một worker cho mỗi nhóm đang hoạt động |

```powershell
.\lambda2\stack.ps1 r1 init
.\lambda2\stack.ps1 r1 start live
.\lambda2\stack.ps1 r1 start forecast
.\lambda2\stack.ps1 r1 status
.\lambda2\stack.ps1 r1 stop forecast
.\lambda2\stack.ps1 r1 stop live
```

Lệnh `resume` dựng lại các chế độ đã lưu trong /var/lib/gomo/v2/modes.json. Lệnh `stop` cần tên chế độ và chỉ dừng unit riêng khi hết phụ thuộc. Kafka, HDFS, Hive và MySQL do môi trường phục hồi sở hữu, giữ nguyên khi V2 dừng. Khi không còn M17, gọi status để kiểm tra tuổi backlog nếu broker còn mở. Giữ các tệp trạng thái, hàng đợi và offset cùng nhau. Xem các cảnh báo retention trước khi quyết định dừng lâu. Các cảnh báo thiếu offset, mất dữ liệu, thiếu DB hoặc lag tăng cần được xử lý trước khi chuyển quyền.

P1 dùng SQLite tách biệt để thử vòng đời. G08 lưu W2 và offset vào hàng đợi thử, không tạo ORC hoặc marker giờ. Chế độ recovery không tự kích hoạt M09. Phép thử Hive chuyển kiểm tra kết nối V2 sang cổng đóng, không tắt Hive. MySQL phục vụ và M11 hai bộ đọc nằm trong P2. Chưa chuyển luồng thật, đăng ký bù G07 hay triển khai Batch mới.
