# Nghiệm thu P4 · GO-MO-P0 · 18/12/2026

**Đạt 5 bước trong phạm vi bản sao** theo [kế hoạch chuyển đổi 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md). GO-MO gốc tắt từ trước khi thử. V1 phục hồi vẫn giữ cổng 8767. V2 chỉ công bố trong vùng thử. [Cách chạy và quay lại](README.md).

## Kết quả theo bước

| Bước | Kết quả và bằng chứng |
|---|---|
| P4.1 · G05 | Từ Clean P3, kiểm tra mã băm W2 và hình chiếu V1 ở 12 mốc. [Ngắt tiến trình tại 11/12](../../tests/runtime/lambda2_a18/p4/01-warm.json) khi hàng đợi còn trống. Mốc thứ 12 nằm trong vùng chờ. [Sau khôi phục](../../tests/runtime/lambda2_a18/p4/01-resume.json) chỉ một phiên được xếp hàng, gồm manifest và 27 phần. 53.268 cặp ID–chân trời duy nhất khớp hai chỉ số và giờ đích so với Predictor CPU và V1. Mã phiên giữ nguyên. |
| P4.2 · Thời gian | [Biên thời gian](../../tests/runtime/lambda2_a18/p4/02-clock.json) ngày 08/01/2022 theo Madrid. Mốc gốc 12:45, cuối W2 13:00, 12 giờ đích từ 13:00 đến 15:45. Bỏ qua bốn cửa sổ có nhãn giờ không tồn tại hoặc mơ hồ, hai ca sau chuyển mùa hợp lệ. Giữ mốc dữ liệu nguồn 15/12/2026 và ghi riêng thời điểm công bố thử 18/12/2026. |
| P4.3 · Manifest | [Manifest](../../tests/runtime/lambda2_a18/p4/model.json) ghim SHA-256 checkpoint, thứ tự 4.439 ID, 12 mốc lịch sử và 12 chân trời. [10/10 ca âm](../../tests/runtime/lambda2_a18/p4/03-model.json) bị từ chối, gồm đảo thứ tự, sai manifest, ID bị thay rồi tính lại checksum, sai checksum và sai checkpoint ở cả hai nhánh. G06 và G07 ráp đúng kết quả bằng metadata, không nạp trọng số. |
| P4.4 · G06 và G07 | Ngắt [G06](../../tests/runtime/lambda2_a18/p4/partial-G06.json) và [G07](../../tests/runtime/lambda2_a18/p4/partial-G07.json) ở 26/27, chưa commit offset và không cho ráp phiên thiếu. [Phục hồi đủ 27 phần](../../tests/runtime/lambda2_a18/p4/04-transfer.json). Ngắt [trước commit MySQL](../../tests/runtime/lambda2_a18/p4/before-commit.json) không lộ dòng. Ngắt [sau commit](../../tests/runtime/lambda2_a18/p4/after-commit.json) giữ đủ phiên trong lúc [G07 chờ Hive](../../tests/runtime/lambda2_a18/p4/waiting.json). Thử lại từng nhánh không đổi giờ công bố, không thêm phiên. |
| P4.5 · M10 | [Sáu phiên M10](../../tests/runtime/lambda2_a18/p4/05-batch.json) có tổng cộng 319.608 dòng khớp ORC cũ. Ba phiên có 4 mốc và hai phiên có 8 mốc chạy theo đường lịch sử thiếu. Phiên 12 mốc đủ điều kiện tái sử dụng, chạy lại Predictor cho kết quả trùng. Đổi riêng từng điều kiện của bảy trường nhận dạng đều chặn tái sử dụng. Ánh xạ ID cũ còn nguyên. |

### Đọc lại và định danh

- [G06 công bố](../../tests/runtime/lambda2_a18/p4/04-sinks.json) lúc 14:11:02 UTC. [M17](../../tests/runtime/lambda2_a18/p4/m17.json) tách thời gian phục vụ, ghi ORC và đăng ký Hive. G07 xác minh schema và vị trí phân vùng, tạo marker sau khi đăng ký thành công ở lần thứ hai. Mất kết nối được mô phỏng qua cổng đóng chỉ cho G07, dịch vụ Hive của V1 giữ nguyên.
- [Đọc lại sau khi thử lại hai nhánh](../../tests/runtime/lambda2_a18/p4/04-readback.json) xác minh từng giá trị ở MySQL và ORC. Truy vấn Hive đếm 53.268 dòng, 4.439 ID, chân trời 15–180 phút. Không có mẫu hợp lệ thì không xếp hàng. Ngưỡng 80% chặn ở 42.614 cặp hợp lệ và cho phép ở 42.615. Phép thử ngưỡng trong bộ nhớ không gửi thêm vào Kafka.
- Phiên G05 `93958aa7…` giữ ID nguồn Kafka nhờ dùng cùng phiên bản cửa sổ, thời điểm có dữ liệu và checksum từng phần. Phiên M10 `f86b2d2f…` của cùng mốc 12:45 dùng danh tính từ marker Clean, snapshot và mô hình. Hai ID khác nhau dù giá trị dự báo giống nhau. Không ghi đè phiên Batch hay đếm phiên này thành dự báo trực tiếp mới.

### Bảo toàn hệ thống

[Kiểm toán](../../tests/runtime/lambda2_a18/p4/06-audit.json) ghi nhận [233 mẫu](../../tests/runtime/lambda2_a18/p4/watch.jsonl) trong 500,55 giây, khoảng cách lớn nhất 11,73 giây. Không lỗi mẫu, không tái cân bằng ở 7 nhóm V1. PID 19 dịch vụ giữ nguyên trong khoảng đo. [Trước](../../tests/runtime/lambda2_a18/p4/before.json) và [sau](../../tests/runtime/lambda2_a18/p4/after.json) khớp thành viên, 21 offset, checksum phút và dự báo. Lag cuối bằng 0. Hai nhóm thử đã nhận đủ dữ liệu. [V1 phục hồi sẵn sàng](../../tests/runtime/lambda2_a18/p4/final.json) trước khi đóng.

[57 kiểm thử V1](../../tests/runtime/lambda2_a18/p4/regression.log) và 8 kiểm thử P0–P1 đều đạt. [Bản gốc](../../tests/runtime/lambda2_a18/p4/original.json) đối chiếu SHA-256 của 248 tệp và kích thước, thời điểm sửa ổ VHDX. P4 không băm lại toàn bộ ổ.

**Giới hạn** — Đây là phát lại có kiểm soát cùng các ca ngắt tiến trình. Thời gian từng nhánh bao gồm thời gian chờ và thử lỗi. Chưa đo độ trễ khi chạy liên tục 24 giờ, tải cảm biến thật hoặc mất toàn bộ máy. Không thay đổi lịch M10, máy chủ M11 hay chuyển quyền phục vụ chính thức.
