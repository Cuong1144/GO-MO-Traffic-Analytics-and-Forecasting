# P4 · Dự báo, phục vụ và lưu trữ độc lập

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

[Nghiệm thu P4](NGHIEM_THU.md) · [Thiết lập bản sao](../README.md) · [Đầu vào P3](../p3/README.md)

P4 kiểm tra ba bước độc lập sau khi nhận W2. G05 chạy mô hình, G06 ghép dự báo để đọc và G07 lưu trữ vào HDFS/Hive.

- `warm` dựng lại 12 mốc W2 từ Clean đã xác minh, đối chiếu mã băm P3 trên cả hai định dạng. Chỉ 11 mốc đầu vào W3. Tiến trình con dừng sau khi ghi SQLite. `resume` kiểm tra thứ tự ID, ma trận và phiên bản, nạp mốc thứ 12 rồi so với Predictor và kết quả V1. Mốc có dữ liệu nguồn dùng lại giá trị trong manifest cũ để so đúng cùng phiên. Thời gian phục vụ mới ghi ở MySQL.
- `clock` kiểm tra quy tắc thời gian Madrid. `model` xác minh checkpoint cục bộ theo SHA-256 chốt từ P0 rồi tạo manifest và mã băm trong vùng trạng thái riêng. Cả hai tệp ở cùng miền tin cậy của bản sao. Không dùng làm chữ ký khi phân phối ra máy khác.
- `transfer` đọc hàng đợi G05, kiểm tra số bản đã phát trên topic riêng, khôi phục từng nhóm từ SQLite sau khi ngắt ở phần 26/27. Giữ nội dung hàng đợi đã gửi để đối chiếu, ghi xác nhận riêng trong bảng acknowledged. Chỉ dùng topic mới cho mỗi đợt và một tiến trình phát. Mỗi nhóm G06 và G07 giữ ba phân vùng.
- `sinks` tạo kho MySQL riêng, dùng tài khoản đọc và nhập P2. G06 ghi đầu phiên và 53.268 điểm trong một giao dịch. G07 lưu ORC Snappy và manifest bất biến qua WebHDFS, giữ yêu cầu đăng ký trong bảng registration, chỉ ghi marker sau khi xác minh Hive. Các bước có ngắt tiến trình và mô phỏng cổng đóng chỉ dùng trong bộ thử.
- `status` ghép kết quả M17 với ba trạng thái phục vụ, lưu ORC và đăng ký Hive. `verify` đọc lại từng dòng MySQL và ORC, kiểm tra tổng hợp qua Hive cùng ngưỡng phủ. `batch` nhập các mốc Clean theo thời gian công bố gốc và so các phiên M10. Phiên thiếu lịch sử luôn chạy đường riêng. `audit` kiểm tra dịch vụ, broker và Oozie.

Đợt đã nghiệm thu dùng `P4_RUN=p4`. SQLite và manifest ở `/var/lib/gomo/v2/p4`, topic `gomo.v2.p4.forecast`, MySQL và Hive cùng tên `gomo_p4` ở hai hệ thống riêng, HDFS dưới `/gomo/v2/p4/forecast`. Các tệp bằng chứng nằm trong `tests/runtime/lambda2_a18/p4`. Không công khai thư mục runtime hoặc ổ đĩa.

## Thử lại và quay lui

Với cùng P4_RUN, khi đã nhận đủ các phần, lệnh `bash lambda2/p4/run.sh status` đọc tình trạng hiện tại. Nếu G06 bị ngắt sau khi tạo schema, dùng `bash lambda2/p4/run.sh retry G06` để kiểm tra phiên đã commit hoặc công bố từ vùng chờ. Nếu G07 đang chờ Hive, dùng `bash lambda2/p4/run.sh retry G07` sau khi Hive sẵn sàng. Hai lệnh đều không cần chạy lại mô hình hay phát lại topic. Không dùng lệnh thử lỗi sinks để vận hành lại cửa sổ đã hoàn tất.

Khi phải quay lại, dừng các tiến trình thử của đợt, giữ SQLite, hàng đợi, offset, manifest và ánh xạ ID. Kiểm tra V1 ở cổng 8767 và phiên lịch sử đã xác minh. Trong phạm vi thử, V1 luôn giữ quyền phục vụ nên không cần đổi định tuyến. Không xoá marker hoặc reset offset để xử lý sai khác. Các lệnh P4 không dừng cụm gốc.
