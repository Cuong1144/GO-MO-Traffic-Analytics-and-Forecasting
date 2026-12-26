# Chuyển GO-MO từ V1 sang Lambda V2

[Sơ đồ V2 ban đầu](docs/images/archive/architecture-v2-plan.png) có cả các nhánh mở rộng dự kiến. Xem [kiến trúc đã nghiệm thu](PHAN_RA_KIEN_TRUC_GO_MO.md) để đối chiếu. [V2](V2_CA_NHAN.md) hiện là bản chính của dự án cá nhân. [V1](PHAN_RA_KIEN_TRUC_GO_MO_V1.md) dùng dự phòng. Máy thử P0 đã gỡ.

## Vì sao thay đổi

Ở V1, G01 chuyển dữ liệu Raw qua Flume cho xử lý lô. V2 giữ Raw để truy vết và cho G08 đọc cùng khung 15 phút với G05. Nhờ đó lịch xử lý lô không phải chờ dự báo.

## Các bước kiểm chứng

| Giai đoạn | Câu hỏi cần trả lời | Bằng chứng |
| --- | --- | --- |
| P0–P1 | Có phục hồi được bản sao và cô lập cấu hình khỏi V1? | [Phục hồi](lambda2/NGHIEM_THU.md) |
| P2–P3 | Dữ liệu gốc, danh mục và thống kê phút có khớp sau khi phát lại? | [Kho phục vụ](lambda2/p2/NGHIEM_THU.md) · [W1/W2](lambda2/p3/NGHIEM_THU.md) |
| P4–P5 | Dự báo và xử lý lô có thể hoàn tất độc lập? | [Dự báo](lambda2/p4/NGHIEM_THU.md) · [Đối chiếu giờ](lambda2/p5/NGHIEM_THU.md) |
| P6–P7 | Có thể đổi tuyến, đọc bù và quay lui? | [Thử rút gọn](lambda2/p6/NGHIEM_THU_RUT_GON.md) · [Chuyển từng chức năng](lambda2/p7/NGHIEM_THU.md) |
| P8 | Hệ thống có nhận dữ liệu mới, tự chạy lô và khôi phục sau gián đoạn? | [Thử trên P0](lambda2/p8/README.md) · [LAB độc lập](tests/cleanlab/NGHIEM_THU.md) |

## Điều kiện công bố

Kiểm tra đúng phiên bản danh mục, đủ khung và offset, kết quả M08 khớp thống kê phút và M17 không còn tồn đọng cuối lượt. Giữ bản đã xác minh khi lượt mới chưa đạt. Xem [kiến trúc chạy thực tế](PHAN_RA_KIEN_TRUC_GO_MO.md).

Các bài rút gọn trên laptop chưa xác nhận khả năng phục vụ liên tục 24 giờ hay sẵn sàng cho production.
