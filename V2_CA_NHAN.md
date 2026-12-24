# GO-MO Lambda V2 · Bản chính thức cho dự án cá nhân

[Sơ đồ V2](pipeline-go-mo-lambda-2.html) · [Phân rã kiến trúc](PHAN_RA_KIEN_TRUC_GO_MO.md) · [Phiên bản dự phòng](PHAN_RA_KIEN_TRUC_GO_MO_V1.md)

## Khởi động

Từ thư mục gốc trên Windows với WSL2 và GO-MO-R1-LAB đã cài, chạy lệnh sau rồi giữ cửa sổ PowerShell mở.

```powershell
python gomo.py
```

- [Trang chính](http://127.0.0.1:28888/) cập nhật mỗi 3 giây. Trang theo dõi lượt đang chạy hoặc lượt đã công bố gần nhất qua API nội bộ. Đọc W1 của cảm biến 1001 từ SQLite ở chế độ chỉ đọc, 24 vị trí M17, lịch Batch và kết quả M08. Nút **Xem lại 180 phút** chỉ phát lại số liệu W1 trong trình duyệt.
- [Trang chi tiết](http://127.0.0.1:28888/details) tiếp tục dùng bản M11 đã xác minh trong khi xử lý lượt mới. Dashboard chỉ lắng nghe tại 127.0.0.1. Khi phiên đang chạy, mở lại địa chỉ trên thay vì chạy lệnh lần thứ hai.
- Ctrl+C đóng cổng giao diện. Không dùng wsl --shutdown vì thao tác này dừng tất cả môi trường WSL. Nếu cần quay lại V1, đóng giao diện V2 khi hàng đợi rảnh và dùng quy trình V1 cũ trong README. V2 có nhóm Kafka riêng. P0 đã được gỡ.
- V2 tiếp tục sử dụng môi trường cách ly GO-MO-R1-LAB để không cần nhân bản ổ đĩa. Đây là bản chính thức ở cấp dự án cá nhân. Cờ production trong biên nhận vẫn là HOLD.

## Dung lượng và tải mới

Lệnh mặc định không gửi lượt mới. Dùng `--status` để kiểm tra trạng thái và `--replay ID` để gửi lượt mô phỏng mới khi không có phiên dashboard chính. Khi khởi động nguội, hãy đợi dịch vụ nạp dữ liệu trước khi mở trang.

V2 hiện nằm trong `tests/runtime/v2-official/ext4.vhdx` trên ổ D. Trình khởi động đọc vị trí đăng ký WSL, kiểm tra ổ chứa V2 còn tối thiểu 26 GiB và ổ hệ thống còn tối thiểu 18 GiB trước khi gửi tải. Các mức này chỉ áp dụng cho bộ khởi động. Dữ liệu nguồn CSV được nén trong suốt bằng Windows, giữ nguyên đường dẫn và nội dung.

**Không xóa toàn bộ tests/runtime hoặc M00/runtime khi dọn dẹp.** Giữ đĩa V2 ở trên, `tests/runtime/lambda2_a18/cold.vhdx.gz` cùng `cold.json` (ảnh phục hồi và thông tin kiểm tra) và `M00/runtime/wsl` (V1). Không xóa đĩa WSL bằng lệnh dọn tệp thông thường. Dùng `wsl.exe -l -v` để kiểm tra trạng thái.

Ngày 24/12/2026, đã gỡ bản sao WSL `GO-MO-P0` sau khi V2 chạy độc lập lượt mô phỏng `e2e1080` với P0 và V1 cùng tắt. M07 hoàn thành 4 tác vụ, M08 khớp 3 giờ, M17 ghi 110 mẫu gồm 14 mẫu đồng thời với Batch. Sau khi gỡ, API vẫn trả `sim_e2e1080_688efa21`. Xem biên bản cục bộ trong `tests/runtime/lab/retire-p0/`. Các bước dùng P0 trong biên bản cũ chỉ có giá trị lịch sử.

## Nghiệm thu khởi động nguội sau khi gỡ P0

Ngày 24/12/2026, cả V1 và V2 đều đã dừng. Khi chạy `python gomo.py`, chỉ V2 khởi động, khôi phục `e2e1080` rồi xử lý lượt mới `e2e4355`. Trong 66 lần quan sát WSL, chỉ `GO-MO-R1-LAB` hoạt động. Ba lần đọc `/data` đầu tiên báo HTTP 503 trong khi chờ mẫu đầu lượt. Các lần tiếp theo đều thành công. Trang chi tiết vẫn phục vụ bản trước cho tới khi công bố `sim_e2e4355_053cdc51`.

- M13 phát 799.020 bản ghi mô phỏng, W1 chốt 180 phút và W2 chốt 12 khoảng. M07 hoàn tất ba kỳ giờ và một kỳ tổng hợp. M08 khớp cả ba giờ. M11 trả 53.268 điểm dự báo.
- M17 thu 117 mẫu trong 582,204 giây, trong đó 15 mẫu khi Batch chạy. Cả 24 vị trí đều hết tồn đọng cuối lượt. Từ biên nhận đầu đến khi xác minh xong mất 619,921 giây. API M11 có p95 khoảng 31 ms trên máy thử. Xem [benchmark 5 lượt](benchmarks/README.md).
- Bằng chứng cục bộ nằm trong `tests/runtime/lab/cold-after-p0/` và `tests/runtime/lab/e2e4355/`. Lệnh dưới đây chỉ kiểm tra biên nhận của lượt này và không cần P0.

```powershell
python -B -c "import sys;sys.path.insert(0,'tests/cleanlab');from audit import BASE,simulation;print(simulation(BASE/'e2e4355',verify_recovery=True))"
```

## Lịch sử tích hợp · e2e7325

Lượt đã lưu e2e7325 là dữ liệu mô phỏng tăng tốc, 4.439 cảm biến, 799.020 bản ghi, 53.268 điểm dự báo. Bốn tác vụ M07 hoàn tất, M08 khớp cả 3 giờ. Có 178 mẫu M17, gồm 43 mẫu khi chạy Batch. Lag cuối bằng 0. Đây là lượt thử lại sau lỗi Kafka của e2e3108. Không tạo lượt tải mới khi chuyển bản chính. Dùng `python -B tests/cleanlab/ui_check.py e2e7325` khi cổng 28888 rảnh và LAB đang chạy đúng lượt này để thử giao diện bằng Chrome.

## Biên bản lịch sử e2e8905


- Dữ liệu mô phỏng M13 tăng tốc, 4.439 ID của checkpoint × 180 phút, không dùng số đo trực tiếp. Kafka xác nhận 799.020 bản ghi. Ba phân vùng lần lượt có 272.700, 272.700 và 253.620 bản ghi. HDFS có 88 tệp thô.
- Speed Layer xử lý 180 cửa sổ phút, 12 cửa sổ 15 phút. G05 có 12 cửa sổ. M07 hoàn thành 4 tác vụ, mỗi tác vụ một lần. M08 khớp 3 giờ với sai lệch 0.
- M17 theo dõi 24 vị trí của V2 trong 739,615 giây, thu 134 mẫu gồm 13 mẫu khi Batch chạy. Lag cuối bằng 0. Mẫu 93 báo unknown_age tại G05 và G08, cùng phân vùng 0 và offset 0 của W2. Kiểm tra chuẩn monitor_check xác minh lại tuổi 45.948 ms bằng dấu thời gian Kafka. Kiểm tra nghiêm ngặt yêu cầu tuyệt đối không có cảnh báo thô vẫn báo lỗi. Phép thử thay sai offset đã bị từ chối.
- 53.268 điểm dự báo. API p95 29,25 ms trên 30 lượt đọc. Chrome đối chiếu đủ 12 mốc của cảm biến 1001 với API. Trong khi chạy vẫn đọc được e2e3955. Sau khi xuất bản, khởi động lại dịch vụ đọc và khởi động nguội toàn LAB đều giữ đúng mã dự báo 393e92ae của e2e8905.
- P0 giữ nguyên 45 vị trí Kafka, PID dịch vụ, hàng đợi và dự báo e2e9636. LAB đã dừng sau thử. Không chuyển tuyến vận hành.
- Tệp bằng chứng cục bộ nằm trong tests/runtime/lab, gồm personal-result.json, personal-restart.log, personal-boot.txt, ui-sim_e2e8905_f029135a.json và thư mục e2e8905.

## Kiểm tra ngoại tuyến và tái hiện biên bản cũ

Lệnh đầu dùng riêng bộ bằng chứng lịch sử e2e8905, gồm cả ảnh chụp trạng thái P0 trước đây. Để kiểm tra V2 sau khi gỡ P0, dùng lệnh ở mục khởi động nguội.

```powershell
python -B tests/cleanlab/personal.py e2e8905
python -B -m unittest discover -s tests/cleanlab
python -B -m unittest discover -s tests/p8_disk_audit -p test_r1.py
python -B -m unittest lambda2.p8.e2e.test_live
```
