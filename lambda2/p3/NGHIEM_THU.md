# Nghiệm thu P3 · GO-MO-P0 · 18/12/2026

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

**Đạt 5 bước trong phạm vi phát lại trên bản sao** theo [kế hoạch chuyển đổi 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md). V1 giữ nguyên quyền phục vụ. Mã thử, SQLite và MySQL W1 được tách riêng. Chưa chuyển giao diện, luồng cảm biến hoặc quyền công bố sang V2.

| Bước | Kết quả |
|---|---|
| P3.1 · G02 | 803.459 bản ghi Raw lịch sử khớp offset và mã băm trên ba phân vùng. Sau 4.439 lần gửi lại còn 799.020 khóa. Thử Kafka riêng với 1.097 đầu vào, 1.084 Clean, 12 lần lặp và một xung đột vào DLQ. Sau khi ngắt, 1.085 mục trong hàng đợi bền vững, Kafka chưa nhận commit. Đọc lại và commit sau 9,88 giây. |
| P3.2 · G03 | Đối chiếu 4.439 ID × 180 phút × 4 cửa sổ bằng tổng tích lũy tính từ SQLite V1. Khớp 3.196.080 trường hợp, 180 tổng mạng và 4.440 dòng tổng ngày. Khôi phục vòng đệm ở phút 60. Kiểm tra lô MySQL thiếu phần chưa hiện và gửi lặp không tăng tổng. Ở phép thử Kafka, 90 lô chờ trước commit được phục hồi đủ. |
| P3.3 · Hợp đồng W2 | Bốn mẫu gồm trung bình nửa lên, nguồn 15 phút có cờ nội suy, lỗi đọc và cửa sổ mất hết dữ liệu. Ba bản có dữ liệu qua kiểm tra của G05 V1 ở SQLite tạm. Hai bộ đọc từ chối 32 trường hợp sai. |
| P3.4 · G04, G05 và G08 | Sau kiểm tra bộ đọc mới bật G04 thử. Hai nhóm nhận đủ 76 bản W2, gồm 72 khóa tổng hợp và bốn nguồn 15 phút. 53.268 khóa lịch sử quy về schema cũ khớp từng ID, từng mốc với M14. Cả 12 mã băm của tập ID sự kiện khớp M17 V1. |
| P3.5 · Chính sách và hiệu chỉnh | Thử phân vùng chậm, im lặng, hạn chốt trực tiếp, kết thúc replay, thiếu phút, thiếu cảm biến, mất cửa sổ, ngưỡng 80%, chuyển ngày, hai lần đổi giờ Madrid và quay lại chính sách cũ ở biên 15 phút. Bản muộn lặp không tạo hiệu chỉnh thứ hai. Khi W1 đóng trước W2, W2 vẫn nhận đúng mẫu. M17 lưu bản W2 tính lại từ 10 thành 11, bảo toàn bản gốc. Mã băm 9 phiên và 479.412 điểm dự báo trước và sau khớp nhau. |

## Giới hạn

Bộ lớn phát lại từ kho G01 đã kiểm chứng ở P2. Phép ngắt worker dùng Kafka thật trên bản sao với lô nhỏ. G03 từng gặp lỗi quyền khóa ghi trong lần khôi phục đầu, đã chuyển sang khóa đọc chia sẻ và chạy lại từ checkpoint. Mốc 2,95 giây của G03 chỉ tính lần chạy lại thành công. Thử hạn chốt dùng đồng hồ điều khiển được. M17 ghi hiệu chỉnh theo phiên trong vùng thử, không phát lại dự báo hay sửa dữ liệu chính thức.

Đây chưa phải phép thử toàn tuyến 45×, vận hành 24 giờ hoặc nguồn cảm biến thật. G05 và G08 chỉ được nghiệm thu phần nhận và giải mã W2. Suy luận và xuất ORC thuộc P4, P5. [Cách chạy lại và quay lui](README.md).

[Hợp đồng W2](contract.py) · [Cách xử lý](README.md)
