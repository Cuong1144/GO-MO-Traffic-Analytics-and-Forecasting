# GO-MO-P0 · Phục hồi T06 và P7 ngày 19/12/2026

**Đã dừng, không đạt thời lượng.** Xem [đối chiếu nắp máy](../../tests/runtime/lambda2_a18/lid-p6f-p7e/doi-chieu-20261220.md) và [quy trình thay thế](DE_XUAT_T06_LAPTOP.md). Nội dung dưới đây mô tả lịch sử GO-MO-P0. Giờ Việt Nam.

## Nguồn điện và nắp máy

Mốc cũ [Windows 506 và 507](../../tests/runtime/lambda2_a18/p8prep/20261219T154907969348Z/lid-events.json) cho thấy máy chuyển sang Modern Standby do nắp. Yêu cầu ngăn ngủ vì không hoạt động trước đây không xử lý hành động gập nắp. [Microsoft mô tả hành động nắp](https://learn.microsoft.com/en-us/windows-hardware/customize/power-settings/power-button-and-lid-settings-lid-switch-close-action) và [giới hạn của SetThreadExecutionState](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-setthreadexecutionstate).

- Lúc 22 giờ 55, [trình bảo vệ](power.py) lưu [cấu hình Turbo cũ](../../tests/runtime/lambda2_a18/p6f/power-before.json), chỉ đổi LIDACTION khi cắm điện từ 1 thành 0. Khi dùng pin vẫn là 1. Không đổi thời gian tắt màn hình, chế độ ngủ khi dùng pin, bảo vệ nhiệt hay Windows Update.
- Kiểm tra lại chế độ và nguồn mỗi phút qua [nhật ký nguồn](../../tests/runtime/lambda2_a18/p6f/power.jsonl). Khi thay chế độ nguồn hoặc thay hành động nắp, chương trình nhường quyền cho người dùng. Không đổi profile trong lúc chạy. Giữ điện AC, để máy trên mặt cứng thoáng và giữ khe tản nhiệt thông suốt. Chưa thử gập nắp vật lý trong phiên đo. Nếu máy cần hút gió qua bàn phím, giữ nắp mở.
- Tự khôi phục khi có kiểm toán T06 và kết quả cuối hoặc báo gián đoạn P7, muộn nhất sau 30 giờ nếu trình bảo vệ còn chạy. Nếu máy khởi động lại hoặc trình bảo vệ bị tắt đột ngột, thiết lập AC có thể còn ở 0. Khi đã kết thúc phép đo, dùng lệnh dưới để trả lại Sleep nếu giá trị vẫn là 0. Lệnh này kết thúc bảo vệ, không dừng WSL.

```powershell
python -B -m lambda2.p6.power restore
```

## Kiểm tra phục hồi và quan sát

1. [19 dịch vụ](../../tests/runtime/lambda2_a18/p6f/recovered.json) khởi động trong bản sao. [Kiểm tra phục hồi](../../tests/runtime/lambda2_a18/p6f/restart-check.json) so checksum phút cuối, dự báo, 21 vị trí V1 và 24 vị trí V2 với mốc p6e trước khi chạy. Tập dịch vụ và PID mới được ghim trong phiên này.
2. T06 `p6f` bắt đầu khoảng 22 giờ 57. Lượt 1× phát lại journal đã chốt, ghi SQLite riêng và so API MySQL đã công bố. Cần 1.440 phút, tối thiểu 86.400 giây, 96 W2, 85 lượt dự báo, ngưỡng P95, độ phủ giám sát và toàn vẹn dữ liệu. Kết quả `p6f/07-audit.json` tách `t06_status` khỏi trạng thái P6 chung. Điều kiện HTTP của API đối chứng 18767 vẫn mở.
3. P7 `p7e` đã [kiểm tra đầu vào](../../tests/runtime/lambda2_a18/p7e/00-preflight.json) và [nạp riêng 60 phút nền](../../tests/runtime/lambda2_a18/p7e/01-prepare.json). W1 bắt đầu lúc 23 giờ, phải qua biên giờ và đủ 3.600 giây. Tiếp theo là bốn kỳ G06, G07, Batch/M08 86.400 giây qua ngày, M03, G01, M07 và quay lui trên bản sao sổ. [Tiến độ W1](../../tests/runtime/lambda2_a18/p7e/progress.json) chỉ là phần W1. Kết luận cuối của lượt diễn tập nằm ở `p7e/09-rehearsal.json`.
4. [Trình tổng hợp](../p7/continuity.py) đã được chạy nền, chờ tối đa 29 giờ. Sau đó kết quả nằm ở `p6f/combined.json`. Xác minh lại các khoảng quan sát, thời lượng, đối chiếu lịch sử và bản gốc. `timed_trials` là kết quả riêng của hai lần đo. Không tự chuyển V1, không cấp quyền P8. [58 bài kiểm thử Windows](../../tests/runtime/lambda2_a18/p6f/regression.log) gồm kiểm thử chính sách nguồn giả lập và từ chối khoảng trống. Thêm 7 bài logic nghiệm thu đã đạt trong WSL.

Đọc tình trạng hiện tại từ thư mục dự án bằng PowerShell. Các lệnh này không mở WSL.

```powershell
python -B -m lambda2.p7.status p7e
Get-Content tests/runtime/lambda2_a18/p6f/power.jsonl -Tail 1
powercfg.exe /qh SCHEME_CURRENT SUB_BUTTONS LIDACTION
```

Khi thiếu dữ liệu, giữ nguyên bằng chứng, kiểm tra nguồn điện, sự kiện ngủ và nhật ký lỗi. Không nối qua khoảng mất quan sát. Muốn kết thúc thử sớm, tạo tệp `stop` trong đúng thư mục phiên cần dừng, chờ lô đang ghi hoàn tất. Không tắt WSL, Kafka hoặc MySQL để dừng một lượt thử.
