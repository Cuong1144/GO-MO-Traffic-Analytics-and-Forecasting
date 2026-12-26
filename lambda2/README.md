# Lambda V2 · Từ bản thử đến hệ thống hiện tại

V2 chạy trên `GO-MO-R1-LAB`. [Mở dashboard](../V2_CA_NHAN.md) · [Kiến trúc](../PHAN_RA_KIEN_TRUC_GO_MO.md) · [Kết quả kiểm thử](../benchmarks/README.md).

## Mã đang dùng

| Chức năng | Điểm bắt đầu |
| --- | --- |
| Khởi động và kiểm tra dung lượng | [gomo.py](../gomo.py) |
| Định tuyến và xử lý sự kiện | [live.py](p8/e2e/live.py) · [stream.py](p8/e2e/stream.py) |
| Dự báo và lưu trữ | [bus.py](p8/e2e/bus.py) · [archive.py](p8/e2e/archive.py) |
| Lịch và xử lý lô | [timer.py](p8/e2e/timer.py) · [batch.py](p8/e2e/batch.py) |
| Kiểm tra và công bố | [acceptance.py](p8/e2e/acceptance.py) · [dashboard.py](p8/e2e/dashboard.py) |

## Lịch sử chuyển đổi

P0 là bản sao dùng để thử nghiệm và đã gỡ. Các lệnh gắn với `GO-MO-P0` chỉ mô tả môi trường cũ.

1. [P0–P1](NGHIEM_THU.md) kiểm tra phục hồi và cô lập dịch vụ.
2. [P2](p2/README.md) chuẩn bị kho phục vụ. [P3](p3/README.md) tạo thống kê phút và khung 15 phút.
3. [P4](p4/README.md) thử dự báo, [P5](p5/README.md) thử xử lý lô.
4. [P6](p6/README.md) và [P7](p7/README.md) kiểm tra chuyển tuyến và quay lui.
5. [P8](p8/README.md) kiểm tra toàn tuyến trước khi [chạy độc lập trên LAB](../tests/cleanlab/NGHIEM_THU.md).
