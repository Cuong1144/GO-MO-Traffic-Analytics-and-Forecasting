# P8 · Biên bản chuẩn bị ngày 19/12/2026

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

**Đã hoàn thành phần chuẩn bị ngoại tuyến. Quyết định vận hành vẫn là HOLD.** Tổng hợp tại 22 giờ 49 · [Cách chạy lại](README.md) · [Ma trận thử và phục hồi](KICH_BAN.md).

| Mốc | Bằng chứng |
|---|---|
| 15 giờ 23 | W1 của p7d đạt 60/60 mẫu trong hơn 3.600 giây. Có 1.072 lượt HTTP không lỗi, P95 22,61 ms, khoảng cách lớn nhất 8,72 giây. Độ trễ công bố lớn nhất 26,49 giây. Đồng bộ đạt 180 phút dữ liệu. |
| 15 giờ 39 | G06 ghi một lượt 53.268 điểm trong bốn lượt cần thiết. Chưa có quyết định đạt G06. |
| 15 giờ 53 đến 17 giờ 03 | Windows Kernel-Power 506 và 507 ghi Modern Standby do nắp máy từ 15 giờ 53 phút 02 đến 17 giờ 02 phút 57. Khoảng trống T06 là 4.198,85 giây. Sau khi máy thức, bộ điều phối P7 báo dừng, T06 có hai lỗi kiểm tra M17. |
| 17 giờ 25 | Mẫu theo dõi T06 cuối lúc 17 giờ 25 phút 51. Lượt p6e có 107/1.440 phút, 7 W2 và chưa có dự báo. Không đủ điều kiện nghiệm thu 24 giờ liên tục. |
| 22 giờ 47 và 22 giờ 49 | WSL báo GO-MO-P0 và GO-MO đều dừng. Có các sự kiện tắt và khởi động máy sau lần đóng nắp. Chưa xác định chính xác thời điểm WSL dừng. Mẫu M17 cũ bị loại khỏi mẫu phục hồi. Không suy ra trạng thái hiện tại từ số liệu lag trước đó. |

## Phụ thuộc V1 tại thời điểm kiểm kê

| Thành phần | Số tệp | Phụ thuộc cần giữ |
|---|---:|---|
| Flume | 25 | [M02 khởi tạo agent](../../M02/ingest_traffic.py#L159), [G01 gọi M02](../../M16/raw.py#L168). [Đối chiếu P2](../p2/catalog.py#L123) còn đọc CSV cũ. Cần xác nhận G08 bao phủ đầy đủ. |
| Sqoop | 24 | [M03 import](../../M03/import_sensors.py#L146) và [workflow M07](../../M07/workflow.xml#L42) gọi trực tiếp. Tên snapshot lịch sử vẫn được P2 và P7 dùng. |
| Pig | 35 | [M06](../../M06/pig/analytics.py#L174) và [M07](../../M07/workflow.xml#L180) dùng Pig. [M08](../../M08/analytics.py#L68) đối chiếu số liệu, [P5](../p5/reports.py#L105) đọc bản lưu. Cần giữ đầu ra lịch sử. |
| Oozie | 44 | [M00](../../M00/stack.py#L76) kiểm tra API, [M07](../../M07/coordinator.xml) dùng lịch, [M08](../../M08/sources.py#L40), [M10](../../M10/inputs.py#L20) và [demo M11](../../M11/demo.sh#L22) phụ thuộc đường dẫn. [Kiểm thử P5](../p5/audit.py#L50) vẫn truy vấn Oozie. Gỡ sau cùng. |

Xem [phép đo T07](../p6/T07.md) và [kết quả thử đường đọc độc lập](NGHIEM_THU_PHU_THUOC.md).

- Chưa chuyển toàn luồng, chưa bắt đầu tính 7 ngày, chưa tăng tải hoặc worker, thay cấu hình, dừng công cụ hay xóa dữ liệu. Phải xử lý các điều kiện còn mở trước khi tinh giản.
