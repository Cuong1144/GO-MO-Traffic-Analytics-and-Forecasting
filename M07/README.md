# M07 · Điều phối xử lý lô

> V2 dùng bộ hẹn giờ systemd và biên nhận G08 cho Batch. Xem [phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md). Các lệnh chạy trên GO-MO bên dưới thuộc bản nền V1.

## Thứ tự xử lý V1

[Coordinator](coordinator.xml) đợi `_READY` theo giờ. [Workflow](workflow.xml) gọi M05, xác minh Clean và ghi `_CLEAN_READY`. Phiên bản `v17-m10` chạy M10 trước khi xét khôi phục M09. Sau đó M06 chạy Hive và Pig song song, M08 kiểm tra kết quả sau khi hai nhánh hoàn tất.

## Gửi một giờ đã sẵn sàng

Trong WSL `GO-MO`, dùng tài khoản `gomo` tại gốc dự án với `v17-m10` đã triển khai. Đặt `window` theo dạng `year=2022/month=01/day=01/hour=03`. Chọn một lệnh dưới đây. Lệnh thứ hai bật M09.

```bash
bash M07/run.sh workflow --version v17-m10 --window "$window"
bash M07/run.sh workflow --version v17-m10 --window "$window" @M07/recovery.args
```

[Cấu hình M09](recovery.args) bật `--enable-recovery`, chốt SHA-256 mô hình bằng `--model-version` và đặt `--recovery-timeout 720` giây. Hạn bao gồm cả thời gian chạy M10 trên đường Raw. Nếu chọn `--analytics-request` để phát lại Clean đã xác minh, dùng cùng tệp tham số. Đường phát lại không gọi M10.

Sau khi workflow thành công, chạy `bash M07/run.sh outcome "$job"` với mã workflow cha. Lệnh so khớp từng byte đầu vào M06 với `analytics_input.json` của M08, kiểm tra SHA-256 trong manifest, phiên bản và số ô khôi phục. Đọc `requested_model` để biết mô hình được yêu cầu và `model_version` để biết mô hình thực sự áp dụng. Nếu chỉ dùng Clean, xem `reason` và `hours` để phân biệt tắt chủ động, thiếu ngữ cảnh, lỗi hoặc quá hạn.

## Chạy theo lịch

Thêm `--hourly-replay` khi gửi Coordinator để xử lý mỗi giờ đã đóng một lần. Lệnh tạo bản XML riêng theo checksum, giữ đường dẫn workflow đã triển khai, điều kiện `_READY`, thứ tự FIFO và giới hạn một workflow đồng thời. Lịch thường trực vẫn chạy mỗi 15 phút. Chọn khoảng UTC ngoài phạm vi lịch đang chạy. Ngày 08/01/2022, các tick 10:00, 11:00 và 12:00 UTC lần lượt đợi Raw lúc 10:00, 11:00 và 12:00 Madrid do lệch múi giờ một tiếng và chọn giờ đã đóng.

## Checkpoint và xử lý lỗi

Cả `workflow` và `coordinator` nhận `--forecast-checkpoint`. Mặc định dùng `model_du_bao/best_model.pt` ở gốc dự án. Khi nộp, [control.py](control.py) đưa tệp vào `/gomo/oozie/m07/checkpoints/<sha256>.pt`, đọc lại để kiểm tra và truyền `forecastCheckpointSha256`. Coordinator giữ nguyên mã này cho các tick của nó. Thay tệp trên máy sau khi nộp không đổi cấu hình của job đã nộp.

Phiên bản `v17-m10` chạy tuần tự `verify-clean → forecast-m10 → choose-recovery`. Nếu Verify Clean lỗi, M10 không được gọi. Nếu M10 lỗi, workflow đi tới `failed` và chưa mở nhánh phân tích. Giới hạn thời gian M09 vẫn tính từ lúc chốt ngữ cảnh tại Verify Clean, nên khi bật khôi phục cần tính cả thời gian chờ YARN và chạy M10. Phát lại qua `--analytics-request` không tạo Clean mới và đi thẳng qua `verify-replay`.

Xem [điều kiện đầu vào](ready.py), [trạng thái cuối](outcome.py), [kiểm thử điều phối](../tests/check_m07_coordination.py) và [lịch V2](../lambda2/p8/e2e/timer.py).
