# Nghiệm thu P3 · GO-MO-P0 · 18/12/2026

**Đạt 5 bước trong phạm vi phát lại trên bản sao** theo [kế hoạch chuyển đổi 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md). V1 giữ nguyên quyền phục vụ. Mã thử, SQLite và MySQL W1 được tách riêng. Chưa chuyển giao diện, luồng cảm biến hoặc quyền công bố sang V2.

| Bước | Kết quả | Bằng chứng cục bộ |
|---|---|---|
| P3.1 · G02 | 803.459 bản ghi Raw lịch sử khớp offset và mã băm trên ba phân vùng. Sau 4.439 lần gửi lại còn 799.020 khóa. Thử Kafka riêng với 1.097 đầu vào, 1.084 Clean, 12 lần lặp và một xung đột vào DLQ. Sau khi ngắt, 1.085 mục trong hàng đợi bền vững, Kafka chưa nhận commit. Đọc lại và commit sau 9,88 giây. | [Raw](../../tests/runtime/lambda2_a18/p3/01-archive.json) · [Điểm ngắt](../../tests/runtime/lambda2_a18/p3/crash.json) · [Kafka](../../tests/runtime/lambda2_a18/p3/01-transport.json) |
| P3.2 · G03 | Đối chiếu 4.439 ID × 180 phút × 4 cửa sổ bằng tổng tích lũy tính từ SQLite V1. Khớp 3.196.080 trường hợp, 180 tổng mạng và 4.440 dòng tổng ngày. Khôi phục vòng đệm ở phút 60. Kiểm tra lô MySQL thiếu phần chưa hiện và gửi lặp không tăng tổng. Ở phép thử Kafka, 90 lô chờ trước commit được phục hồi đủ. | [W1](../../tests/runtime/lambda2_a18/p3/02-history.json) · [G03 trước commit](../../tests/runtime/lambda2_a18/p3/03-crash.json) · [Đọc bù](../../tests/runtime/lambda2_a18/p3/02-kafka.json) |
| P3.3 · Hợp đồng W2 | Bốn mẫu gồm trung bình nửa lên, nguồn 15 phút có cờ nội suy, lỗi đọc và cửa sổ mất hết dữ liệu. Ba bản có dữ liệu qua kiểm tra của G05 V1 ở SQLite tạm. Hai bộ đọc từ chối 32 trường hợp sai. | [Mẫu và kết quả](../../tests/runtime/lambda2_a18/p3/03-contract.json) |
| P3.4 · G04, G05 và G08 | Sau kiểm tra bộ đọc mới bật G04 thử. Hai nhóm nhận đủ 76 bản W2, gồm 72 khóa tổng hợp và bốn nguồn 15 phút. 53.268 khóa lịch sử quy về schema cũ khớp từng ID, từng mốc với M14. Cả 12 mã băm của tập ID sự kiện khớp M17 V1. | [Kafka](../../tests/runtime/lambda2_a18/p3/04-wire.json) · [12 mốc](../../tests/runtime/lambda2_a18/p3/04-history.json) |
| P3.5 · Chính sách và hiệu chỉnh | Thử phân vùng chậm, im lặng, hạn chốt trực tiếp, kết thúc replay, thiếu phút, thiếu cảm biến, mất cửa sổ, ngưỡng 80%, chuyển ngày, hai lần đổi giờ Madrid và quay lại chính sách cũ ở biên 15 phút. Bản muộn lặp không tạo hiệu chỉnh thứ hai. Khi W1 đóng trước W2, W2 vẫn nhận đúng mẫu. M17 lưu bản W2 tính lại từ 10 thành 11, bảo toàn bản gốc. Mã băm 9 phiên và 479.412 điểm dự báo trước và sau khớp nhau. | [Chính sách](../../tests/runtime/lambda2_a18/p3/05-policy.json) · [Khôi phục](../../tests/runtime/lambda2_a18/p3/05-recovery.json) |

## Bảo toàn và khôi phục

- [Kiểm toán Kafka và API](../../tests/runtime/lambda2_a18/p3/06-audit.json) có hai khoảng đo riêng. [Phiên đầu](../../tests/runtime/lambda2_a18/p3/watch.jsonl) có 458 mẫu trong 1.002 giây. Khi tiếp tục, cả hai WSL đều đã tắt và phiên đầu chưa ghi được trạng thái kết thúc. [Phiên tiếp](../../tests/runtime/lambda2_a18/p3_resume/watch.jsonl) có 65 mẫu trong 137 giây. Không có lỗi mẫu hoặc sự kiện tái cân bằng V1 trong hai khoảng. Khoảng lớn nhất giữa hai mẫu cùng phiên là 12,31 giây. Không suy ra tính liên tục trong khoảng không quan sát.
- [Trước phiên đầu](../../tests/runtime/lambda2_a18/p3/before.json) và [cuối phiên tiếp](../../tests/runtime/lambda2_a18/p3_resume/after.json) khớp 21 offset, checksum phút, ID dự báo và 12 chân trời toàn mạng. Cuối phiên, 19 dịch vụ phục hồi [sẵn sàng](../../tests/runtime/lambda2_a18/p3_resume/final.json), lag V1 bằng 0, G05 vẫn giữ 3 phân vùng gomo.traffic.15m. Năm nhóm thử đã đọc hết. Oozie không còn workflow đang chạy.
- Sau khi mở lại, đọc ngược đủ 270 lô W1 MySQL. Phát lại Clean trong bộ đọc có cờ chính sách, tự chốt 89 phút và chốt phút cuối bằng mốc kết thúc. 90 phút W1 và 72 khóa W2 trùng bản trước khi tắt.
- [57 kiểm thử V1](../../tests/runtime/lambda2_a18/p3/regression.log) và 8 kiểm thử lambda2.test_phases đạt. [So sánh bản gốc](../../tests/runtime/lambda2_a18/p3/original.json) gồm SHA-256 của 248 tệp, kích thước và thời điểm sửa VHDX. Không băm lại toàn bộ ổ trong P3.

## Giới hạn

Bộ lớn phát lại từ kho G01 đã kiểm chứng ở P2. Phép ngắt worker dùng Kafka thật trên bản sao với lô nhỏ. G03 từng gặp lỗi quyền khóa ghi trong lần khôi phục đầu, đã chuyển sang khóa đọc chia sẻ và chạy lại từ checkpoint. Mốc 2,95 giây của G03 chỉ tính lần chạy lại thành công. Thử hạn chốt dùng đồng hồ điều khiển được. M17 ghi hiệu chỉnh theo phiên trong vùng thử, không phát lại dự báo hay sửa dữ liệu chính thức.

Đây chưa phải phép thử toàn tuyến 45×, vận hành 24 giờ hoặc nguồn cảm biến thật. G05 và G08 chỉ được nghiệm thu phần nhận và giải mã W2. Suy luận và xuất ORC thuộc P4, P5. [Cách chạy lại và quay lui](README.md).
