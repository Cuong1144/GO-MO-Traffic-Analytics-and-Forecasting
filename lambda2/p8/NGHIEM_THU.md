# P8 · Biên bản chuẩn bị ngày 19/12/2026

**Đã hoàn thành phần chuẩn bị ngoại tuyến. Quyết định vận hành vẫn là HOLD.** [Tổng hợp tại 22 giờ 49](../../tests/runtime/lambda2_a18/p8prep/20261219T154907969348Z/summary.json) · [Cách chạy lại](README.md) · [Ma trận thử và phục hồi](KICH_BAN.md).

## Phiên đo bị gián đoạn

Giờ Việt Nam. Các phép đo trên bản sao GO-MO-P0 cho thấy các mốc sau.

| Mốc | Bằng chứng |
|---|---|
| 15 giờ 23 | [W1 của p7d](../../tests/runtime/lambda2_a18/p7d/02-timing.json) đạt 60/60 mẫu trong hơn 3.600 giây. Có 1.072 lượt HTTP không lỗi, P95 22,61 ms, khoảng cách lớn nhất 8,72 giây. Độ trễ công bố lớn nhất 26,49 giây. [Đồng bộ](../../tests/runtime/lambda2_a18/p7d/02-aligned.json) đạt 180 phút dữ liệu. |
| 15 giờ 39 | [G06](../../tests/runtime/lambda2_a18/p7d/forecasts.jsonl) ghi một lượt 53.268 điểm trong bốn lượt cần thiết. Chưa có quyết định đạt G06. |
| 15 giờ 53 đến 17 giờ 03 | [Windows Kernel-Power 506 và 507](../../tests/runtime/lambda2_a18/p8prep/20261219T154907969348Z/lid-events.json) ghi Modern Standby do nắp máy từ 15 giờ 53 phút 02 đến 17 giờ 02 phút 57. Khoảng trống T06 là 4.198,85 giây. Sau khi máy thức, [bộ điều phối P7 báo dừng](../../tests/runtime/lambda2_a18/p7d/interruptions.jsonl), T06 có hai lỗi kiểm tra M17. |
| 17 giờ 25 | Mẫu theo dõi T06 cuối lúc 17 giờ 25 phút 51. Lượt p6e có 107/1.440 phút, 7 W2 và chưa có dự báo. Không đủ điều kiện nghiệm thu 24 giờ liên tục. |
| 22 giờ 47 và 22 giờ 49 | WSL báo GO-MO-P0 và GO-MO đều dừng. Có các sự kiện tắt và khởi động máy sau lần đóng nắp. Chưa xác định chính xác thời điểm WSL dừng. [Mẫu M17 cũ](../../tests/runtime/lambda2_a18/p8prep/20261219T154907969348Z/monitor.json) bị loại khỏi mẫu phục hồi. Không suy ra trạng thái hiện tại từ số liệu lag trước đó. |

Đã giữ nguyên p6e và p7d, không nối thời gian qua khoảng trống. Để nghiệm thu lại, dùng nguồn điện ổn định và giữ nắp mở, hoặc dùng máy chạy liên tục. Kiểm tra riêng bản sao, phiên dịch vụ, snapshot, vị trí, marker và các ID trước khi mở lần đo mới. T06 cần đủ 24 giờ từ đầu. W1 đã có bằng chứng riêng. Bộ điều phối hiện tại dùng phiên P7 mới để thực hiện lại chuỗi có thời gian, không tái sử dụng một lượt G06 cũ. Chưa khởi động lại WSL hoặc đổi chính sách nguồn trong lần chuẩn bị này.

## Rà soát phụ thuộc

[Chỉ mục](../../tests/runtime/lambda2_a18/p8prep/20261219T154907969348Z/inventory.json) bao gồm 350 tệp mã và cấu hình của bản sao V1 cùng mã chuyển đổi. Mã băm 248 tệp V1 trên bản sao và bản gốc khớp mốc cơ sở. Kích thước và thời điểm sửa VHDX gốc giữ nguyên. Số tệp dưới đây là số tệp có nhắc tên, có thể giao nhau. Đây chưa phải số tác vụ đang hoạt động.

| Thành phần | Số tệp | Phụ thuộc cần giữ |
|---|---:|---|
| Flume | 25 | [M02 khởi tạo agent](../../M02/ingest_traffic.py#L159), [G01 gọi M02](../../M16/raw.py#L168). [Đối chiếu P2](../p2/catalog.py#L123) còn đọc CSV cũ. Cần xác nhận G08 bao phủ đầy đủ. |
| Sqoop | 24 | [M03 import](../../M03/import_sensors.py#L146) và [workflow M07](../../M07/workflow.xml#L42) gọi trực tiếp. Tên snapshot lịch sử vẫn được P2 và P7 dùng. |
| Pig | 35 | [M06](../../M06/pig/analytics.py#L174) và [M07](../../M07/workflow.xml#L180) dùng Pig. [M08](../../M08/analytics.py#L68) đối chiếu số liệu, [P5](../p5/reports.py#L105) đọc bản lưu. Cần giữ đầu ra lịch sử. |
| Oozie | 44 | [M00](../../M00/stack.py#L76) kiểm tra API, [M07](../../M07/coordinator.xml) dùng lịch, [M08](../../M08/sources.py#L40), [M10](../../M10/inputs.py#L20) và [demo M11](../../M11/demo.sh#L22) phụ thuộc đường dẫn. [Kiểm thử P5](../p5/audit.py#L50) vẫn truy vấn Oozie. Gỡ sau cùng. |

Lúc kiểm tra đầu phiên, Oozie đang hoạt động trên bản sao, không có timer khớp `gomo*` trong danh sách systemd tại thời điểm đó. Chưa xác minh hết lịch bên ngoài, khách đọc, tiến trình ẩn và tích hợp ngoài dự án. Giữ cả bốn thành phần.

## Mốc hiệu năng có thể tái lập

[Tính lại từ mẫu thô](../../tests/runtime/lambda2_a18/p8prep/20261219T154907969348Z/baselines.json) của p6perf2 và p6perf3. Mỗi lượt có 276 mẫu mỗi cổng, tổng 1.656 mẫu cho ba cổng và hai lượt. Hai lần chạy có cùng mã bộ đo và bản công bố. [Hiệu số lượt 3 trừ lượt 2](../../tests/runtime/lambda2_a18/p8prep/20261219T154907969348Z/delta.json) chỉ phản ánh dao động giữa hai lần lặp. Chưa đo lợi ích tối ưu P8.

| Kiểu tải | P95 thử lượt 2, ms | P95 thử lượt 3, ms | P99 V1 lượt 3, ms |
|---|---:|---:|---:|
| Đọc lặp, 1 người | 6,94 | 7,58 | 8,84 |
| Đọc lặp, 2 người | 11,53 | 11,65 | 16,15 |
| Đổi cảm biến, 1 người | 6,39 | 7,48 | 8,83 |
| Đọc lại cảm biến, 2 người | 11,45 | 11,29 | 14,30 |

| Chế độ lượt 3 | Sẵn sàng, giây | CPU, giây | Cận trên tổng RSS đỉnh, MiB |
|---|---:|---:|---:|
| Xem | 3,67 | 3,47 | 58,43 |
| Trực tiếp | 7,11 | 5,50 | 334,86 |
| Có Batch | 8,48 | 6,69 | 517,14 |

Tổng RSS đỉnh là tổng các đỉnh từng tiến trình, có thể khác mức dùng đồng thời. Đã lưu số khối I/O và thời gian chờ khóa API. Cần đo thêm khóa DB thực tế, trạng thái nóng/lạnh và tải cao khi đủ điều kiện. [Mẫu ngân sách đọc bù](../../tests/runtime/lambda2_a18/p8prep/20261219T154907969348Z/recovery_template.json) để trống dữ liệu cần đo lại trên cả 45 vị trí. Chưa có biên an toàn cho phép dừng nhóm.

## Kiểm thử và giới hạn

- [51 bài Windows](../../tests/runtime/lambda2_a18/p8prep/20261219T154907969348Z/checks.log) đạt, gồm 11 bài P8 và 40 bài hồi quy. Trước khi WSL dừng, 9 bài P8 ban đầu cũng đạt trực tiếp trên GO-MO-P0. Hai bài bổ sung kiểm tra mẫu quá cũ và giữ dữ liệu chưa đủ điều kiện chỉ chạy trên Windows.
- Phát lại [sổ p7x](../../tests/runtime/lambda2_a18/p7x/return.json) trên SQLite tạm, đủ 7 bước thuận và 7 bước ngược, 4 biên nhận timer, 5 ID dự báo, chênh lệch ba giờ nguồn bằng 0. Đây là kiểm tra bằng chứng diễn tập đã ghi.
- Chưa chuyển toàn luồng, chưa bắt đầu tính 7 ngày, chưa tăng tải hoặc worker, thay cấu hình, dừng công cụ hay xóa dữ liệu. Phải xử lý các điều kiện còn mở trước khi tinh giản.
