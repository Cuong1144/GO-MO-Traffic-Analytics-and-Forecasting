# GO-MO-P0 · Phục hồi T06 và P7 ngày 19/12/2026

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

**Đã dừng, không đạt thời lượng.** Xem đối chiếu nắp máy và [quy trình thay thế](DE_XUAT_T06_LAPTOP.md). Nội dung dưới đây mô tả lịch sử GO-MO-P0. Giờ Việt Nam.

## Diễn biến

Mốc cũ Windows 506 và 507 cho thấy máy chuyển sang Modern Standby do nắp. Yêu cầu ngăn ngủ vì không hoạt động trước đây không xử lý hành động gập nắp. [Microsoft mô tả hành động nắp](https://learn.microsoft.com/en-us/windows-hardware/customize/power-settings/power-button-and-lid-settings-lid-switch-close-action) và [giới hạn của SetThreadExecutionState](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-setthreadexecutionstate).

## Kiểm tra sau phục hồi

1. 19 dịch vụ khởi động trong bản sao. Kiểm tra phục hồi so checksum phút cuối, dự báo, 21 vị trí V1 và 24 vị trí V2 với mốc p6e trước khi chạy. Tập dịch vụ và PID mới được ghim trong phiên này.
2. T06 `p6f` bắt đầu khoảng 22 giờ 57. Lượt 1× phát lại journal đã chốt, ghi SQLite riêng và so API MySQL đã công bố. Cần 1.440 phút, tối thiểu 86.400 giây, 96 W2, 85 lượt dự báo, ngưỡng P95, độ phủ giám sát và toàn vẹn dữ liệu. Kết quả `p6f/07-audit.json` tách `t06_status` khỏi trạng thái P6 chung. Điều kiện HTTP của API đối chứng 18767 vẫn mở.
3. P7 `p7e` đã kiểm tra đầu vào và nạp riêng 60 phút nền. W1 bắt đầu lúc 23 giờ, phải qua biên giờ và đủ 3.600 giây. Tiếp theo là bốn kỳ G06, G07, Batch/M08 86.400 giây qua ngày, M03, G01, M07 và quay lui trên bản sao sổ. Tiến độ W1 chỉ là phần W1. Kết luận cuối của lượt diễn tập nằm ở `p7e/09-rehearsal.json`.
4. [Trình tổng hợp](../p7/continuity.py) đã được chạy nền, chờ tối đa 29 giờ. Sau đó kết quả nằm ở `p6f/combined.json`. Xác minh lại các khoảng quan sát, thời lượng, đối chiếu lịch sử và bản gốc. `timed_trials` là kết quả riêng của hai lần đo. Không tự chuyển V1, không cấp quyền P8. 58 bài kiểm thử Windows gồm kiểm thử chính sách nguồn giả lập và từ chối khoảng trống. Thêm 7 bài logic nghiệm thu đã đạt trong WSL.

Khi thiếu dữ liệu, giữ nguyên bằng chứng, kiểm tra nguồn điện, sự kiện ngủ và nhật ký lỗi. Không nối qua khoảng mất quan sát. Muốn kết thúc thử sớm, tạo tệp `stop` trong đúng thư mục phiên cần dừng, chờ lô đang ghi hoàn tất. Không tắt WSL, Kafka hoặc MySQL để dừng một lượt thử.

[Theo dõi nguồn điện](power.py) · [Đối chiếu tính liên tục](../p7/continuity.py)
