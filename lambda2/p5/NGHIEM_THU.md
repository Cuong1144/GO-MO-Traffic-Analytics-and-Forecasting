# Nghiệm thu P5 · 18/12/2026

**Đạt trong phạm vi phát lại trên GO-MO-P0.** Đợt `p5` dùng luồng `sim_e2e_20261215` ngày đo 08/01/2022, 4.439 ID, 12 mốc W2. [Hướng dẫn chạy và quay lui](README.md) · [Kế hoạch chuyển đổi](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md).

## Kết quả từng bước

| Bước | Phép kiểm và kết quả | Bằng chứng cục bộ |
|---|---|---|
| 1 · G08 | Phát 53.268 W2 đảo thứ tự, mốc thứ 11 đến cuối. Sau 4.500 bản ghi cả ba giờ vẫn chờ. Lượt tiếp theo đạt bốn mốc × 4.439 ID mỗi giờ. Offset cuối 18.180, 18.180, 16.908. Kiểm tra thiếu và vắng từng mốc trước và đúng hạn, từ chối mốc thứ năm. | [Phát lại](../../tests/runtime/lambda2_a18/p5/00-replay.json) · [Phần chờ](../../tests/runtime/lambda2_a18/p5/01-wait.json) · [Biên nhận](../../tests/runtime/lambda2_a18/p5/01-g08.json) |
| 2 · M05 | Hive đọc lại 53.268 dòng, 53.268 khớp snapshot. Kiểm tra biên có hiệu lực bằng mẫu riêng. Hai giờ 02:00 ngày 30/10/2022 có offset +02 và +01 ánh xạ sang hai khóa UTC. Chạy lặp giữ nguyên 18 tệp ORC, manifest và marker. | [Clean](../../tests/runtime/lambda2_a18/p5/02-clean.json) · [Chạy lặp](../../tests/runtime/lambda2_a18/p5/06-repeat.json) |
| 3 · M08 | Đọc 803.459 bản ghi Raw, trong đó có 4.439 lần gửi lại, tương ứng 799.020 khóa phút. Tính lại cả 53.268 khóa quý giờ, đối chiếu độ phủ, G01 lưu trữ, G08, Clean V1 và V2. Không có sai khác. | [Đối soát](../../tests/runtime/lambda2_a18/p5/03-reconcile.json) |
| 4 · M06 | Hive và Pig cùng đạt bộ kiểm tra độc lập của M08. Có 53.268 dòng biến động, 53.268 mức giao thông, 1.440 bất thường, 4.439 nhóm cảm biến, 0 đợt ùn tắc, 3 tổng giờ. Bộ riêng 384 dòng có 47 đợt ùn tắc, 38 bất thường, gồm cả NULL, nội suy và khôi phục. | [So sánh và checksum](../../tests/runtime/lambda2_a18/p5/04-reports.json) |
| 5 · M09 | Tắt, thành công, lỗi và quá hạn đều đạt. Mô hình Graph WaveNet thật điền 48 ô trên bộ kiểm soát 16 mốc, hai chỉ số lưu lượng và độ chiếm dụng của 24 ID. Ba nhánh dự phòng chọn Clean, ghi lý do và không điền ô nào. | [Bốn chế độ](../../tests/runtime/lambda2_a18/p5/05-recovery.json) |
| 6 · M07 | Mất worker, lỗi con, ngắt trước và sau marker. Timer nhận lại việc dở và ba việc chờ. Bốn kết quả hoàn tất, thời điểm marker đầu không đổi. Chặn chủ sở hữu thứ hai. Hai lượt quét lại và một lượt timer bổ sung đều không phát hành thêm. Ba yêu cầu dự báo mang trạng thái lỗi giả lập, M06 vẫn hoàn tất. | [Thử lỗi](../../tests/runtime/lambda2_a18/p5/06-faults.json) · [Timer](../../tests/runtime/lambda2_a18/p5/m07.timer.log) · [Sổ chạy](../../tests/runtime/lambda2_a18/p5/06-jobs.json) |

Trong lượt G08 thứ hai, truy vấn dùng nhầm tên cột offset khi bắt đầu dựng ORC. Đã sửa thành `off`, tiếp tục từ SQLite đã commit, kiểm tra lại marker và chạy timer bổ sung thành công. [Nhật ký G08](../../tests/runtime/lambda2_a18/p5/g08.timer.log). Các mã thoát 17, 23, 91, 92, 93 trong phép thử M09/M07 là lỗi chủ động.

## Đối chiếu tổng ngày

| Khoảng bắt đầu UTC | Giờ Madrid | Số khóa | Tổng lưu lượng theo mẫu | Tổng độ chiếm dụng | Tổng tốc độ |
|---|---|---:|---:|---:|---:|
| 09:00 | 10:00 | 17.756 | 23.073.214 | 390.629 | 665.807 |
| 10:00 | 11:00 | 17.756 | 23.071.054 | 390.638 | 665.903 |
| 11:00 | 12:00 | 17.756 | 23.073.814 | 390.640 | 665.855 |
| **Phạm vi phiên ngày** | **10:00–13:00** | **53.268** | **69.218.082** | **1.171.907** | **1.997.565** |

Các tổng cộng số đo từng mẫu để kiểm tra tính tương đương. Tổng lưu lượng theo mẫu dùng đơn vị xe/giờ của đầu vào, không phải số xe đếm được trong ngày. Phiên ngày chỉ có ba giờ. Chưa kiểm chứng chạy liên tục 24 giờ hoặc khi hai giờ Madrid trùng nhãn cùng xuất hiện trong một báo cáo Pig cũ.

## Bảo toàn V1

[Kiểm toán](../../tests/runtime/lambda2_a18/p5/06-audit.json) ghi nhận [362 mẫu](../../tests/runtime/lambda2_a18/p5/watch.jsonl) trong 800,24 giây, khoảng cách lớn nhất 11,75 giây. Không mẫu lỗi, không thay PID của 19 dịch vụ, không tái cân bằng ở bảy nhóm V1. [Trước](../../tests/runtime/lambda2_a18/p5/before.json) và [sau](../../tests/runtime/lambda2_a18/p5/after.json) khớp 21 vị trí Kafka, thành viên, checksum phút và dự báo. Lag cuối bằng 0. Oozie không có workflow đang chạy tại lần kiểm tra cuối.

[57 kiểm thử V1](../../tests/runtime/lambda2_a18/p5/regression.log) và [8 kiểm thử P0–P1](../../tests/runtime/lambda2_a18/p5/regression-windows.log) đều đạt. [V1 trong bản sao sẵn sàng](../../tests/runtime/lambda2_a18/p5/final.json) trước khi đóng. GO-MO gốc đã tắt từ đầu và giữ nguyên. Đối chiếu [trước](../../tests/runtime/lambda2_a18/p5/before-original.json) và [sau](../../tests/runtime/lambda2_a18/p5/original.json) cho thấy 248 tệp có SHA-256 khớp, kích thước và thời điểm sửa VHDX gốc không đổi. Chưa băm lại toàn bộ ổ.

**Giới hạn vận hành** — Đây là kiểm thử trên bản sao, lịch systemd từng lượt và một worker mỗi nhóm. Thông tin hoạt động thực của cảm biến trong snapshot chuẩn vẫn là `unknown`. Ca lỗi M10 dùng tiến trình con thay thế, không gây lỗi lên dịch vụ gốc. P5 không thay đổi Oozie, không chuyển lưu lượng, không triển khai P6.
