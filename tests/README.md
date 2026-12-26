# Kiểm thử GO-MO

## Kiểm tra V2 từ bản clone

Dùng Python 3.10+ tại thư mục gốc. Lệnh sau kiểm tra số liệu trong [CSV và báo cáo](../benchmarks/README.md) mà không mở dịch vụ.

```powershell
python -B -m unittest discover -s tests/cleanlab -p test_benchmark_v2.py
```

## Chọn kiểm thử theo thay đổi

| Phần thay đổi | Kiểm thử |
| --- | --- |
| V2, offset và khôi phục | [LAB](cleanlab/README.md) |
| Dữ liệu thiếu hoặc lỗi khi dự báo | [M10 từ CSV](m10_project/README.md) |
| M13–M17 | [Nguồn](test_m13.py) · [Cửa sổ](test_m14.py) · [Suy luận](test_m15.py) · [Lưu trữ](test_m16.py) · [Giám sát](test_m17.py) |
| Hai nhánh V1 | [100 cảm biến](simulation-100-sensors.md) · [Đối chiếu cùng nguồn](NGHIEM_THU_07.md) |
| Ảnh đĩa lịch sử | [Kiểm toán P0](p8_disk_audit/README.md) |

## Tích hợp M00–M04 trên V1

Chạy trên Windows có PowerShell 7, Python, g++ và ripgrep. Distro `GO-MO` cần có môi trường M00 và snapshot Sensors đã được M03 công bố.

```powershell
pwsh -File tests/run_m00_m04.ps1
```

Bộ kiểm thử dùng hai giờ `00` và `01` ngày 01/01/2022 trích từ toàn bộ CSV Traffic 2022 và toàn bộ CSV Sensors.

Lần chạy tích hợp tạo một cơ sở dữ liệu Hive `gomo_it_…` và dữ liệu dưới `/gomo/m00_m04_checks/` để có thể đối chiếu sau kiểm thử. Các bảng Raw chính của dự án nằm trong `gomo_raw`. Nhật ký được lưu trong `tests/runtime`.
