# LAB Lambda 2.0

> V2 đã cài trên ổ D và hoạt động độc lập sau khi gỡ P0. Dùng [hướng dẫn vận hành](../../V2_CA_NHAN.md) và [sơ đồ hiện hành](../../pipeline-go-mo-lambda-2.html). Phần dưới mô tả cách dựng LAB ban đầu từ P0, chỉ dùng để tra cứu lịch sử.

## Thiết lập ban đầu

Chạy từ gốc dự án trên máy thử Windows với WSL2. Chỉ dùng GO-MO-R1-LAB làm đích ghi. GO-MO-P0 cung cấp phần mềm và danh mục P2 đã ghim SHA. GO-MO giữ nguyên. LAB dùng chung nhân và ngân sách bộ nhớ WSL2.

- create.py nhập Ubuntu Jammy vào LocalAppData, chặn tự gắn ổ đĩa Windows. Cần kiểm SHA-256 rootfs theo M00/runtime/SHA256SUMS trước khi nhập.
- send.py, libs.py và tools.py chép phần mềm từ P0 và gói R1 nội bộ. tools.py cần tests/runtime/lab/traffic.csv gồm 53.016 dòng lịch sử Madrid ngày 02/01/2022 từ 01h00 đến 03h45, không có tiêu đề. Gói, rootfs, dữ liệu và biên nhận riêng nằm ngoài Git.
- setup.py dùng trên LAB mới để cài gói và tạo mạng r1isolated. infra.py cung cấp Hive và công cụ thiết lập. Chạy core.sh rồi hive.sh bên trong mạng này dưới root. reference.py kiểm tra và sao chép riêng snapshot danh mục sang HDFS LAB. Trước khi chạy worker cần cho nhóm gomo quyền đi xuyên thư mục /var/lib/gomo/v2 trong LAB.
- replay.py và paired.py là phép thử lịch sử dùng hai bộ tên nhóm trên broker tạm, chung thư viện. Chạy bằng run.sh và pair.sh trong unit có PrivateNetwork=yes, /tmp tạm và tên distro LAB. Không trỏ vào broker vận hành.
- samples.py lấy mẫu XML công khai và đối chiếu trục cảm biến cục bộ. Đọc mỗi phút không bảo đảm nguồn đo mỗi phút. Các script readers.py, observe.py và connections.py chỉ lấy bằng chứng trên P0. windows.ps1 kiểm kê cấu hình máy Windows.
- Giữ dữ liệu thử bên ngoài Git trong tests/runtime/lab. Không công bố thông tin truy cập hoặc tệp trạng thái. Mọi kết quả thử đều giữ quyết định HOLD cho tới khi có nghiệm thu vận hành.

## Kiểm tra lại

Xem [biên bản](NGHIEM_THU.md). Từ gốc dự án chạy các lệnh sau. Lệnh cuối cần biên nhận collect.py, log thử lịch sử và mẫu XML cục bộ của lượt tương ứng.

```powershell
python -B -m unittest discover -s tests/cleanlab
python -B -m unittest discover -s tests/p8_disk_audit -p test_r1.py
python -B tests/cleanlab/audit.py e2e3955 hive2.log
```

Để kiểm tra Hive, đặt paired.py và hive_batch.py trong /root của LAB. Chạy pair.sh với LAB_HIVE=1 trong mạng r1isolated để truy cập HDFS và Hive nội bộ. Sau khi cài P8 trên LAB, chạy python3 -B reader_slots.py rồi bash restart_check.sh bằng root trong LAB. Hai lệnh này có thể khởi động lại API thử.
