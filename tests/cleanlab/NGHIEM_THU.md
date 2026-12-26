# Nghiệm thu Lambda 2.0 trên LAB ngày 23/12/2026

> Cập nhật 24/12/2026 · [Lượt e2e4355](../../PHAN_RA_KIEN_TRUC_GO_MO.md#kafka-tests) đã xác minh khởi động nguội V2 sau khi gỡ P0. Phần còn lại ghi nhận các thử nghiệm trước đó.

**Dự án cá nhân đã đạt nghiệm thu V2** theo [biên bản e2e8905](../../V2_CA_NHAN.md). HOLD trong các ghi chú lịch sử bên dưới chỉ áp dụng cho vận hành thực tế. Các phép thử dưới đây dùng bản cơ sở 2469229 và công cụ trong thư mục này. Biên nhận thô ở tests/runtime/lab trên máy thử.

## Tải và Batch

- e2e3955 chạy tăng tốc 180 phút mô phỏng × 4.439 cảm biến. Kafka xác nhận 799.020 bản ghi, HDFS có 88 tệp thô. M07 chạy 4 tác vụ, M08 đối chiếu Hive/Tez khớp 3 giờ. M17 có 97 mẫu, 14 mẫu khi Batch chạy, theo dõi 24 vị trí V2, lag cuối bằng 0. API p95 đạt 26,96 ms trên 30 lần gọi.
- hive2.log dùng 53.016 dòng Madrid ngày 02/01/2022, chu kỳ 15 phút. Lượt đầu dừng do ngưỡng RAM. Lượt đạt tạm dừng timer, API, HistoryServer và broker thường trực của LAB, dùng KRaft riêng. Đã bật lại các unit sau thử. Trong 58,694 giây, Hive/Tez khớp 17.672 dòng mỗi giờ trong 3 giờ. M17 lấy 12 mẫu trên 45 vị trí, 8 vị trí trống, lag từ 53.016 trong Batch về 0. Hai bộ nhóm chạy tuần tự cùng mã, khớp lưới dự báo và ID khi cố định thời điểm. Chưa chứng minh hai phiên bản độc lập chạy song song.

## Hai điều kiện ngoài phạm vi cá nhân

1. [Nguồn Madrid](https://informo.madrid.es/informo/tmadrid/pm.xml) trả 12/12 mẫu hợp lệ khi đọc mỗi 60 giây nhưng chỉ có 3 mốc, cách nhau 300 giây. Khớp 4.268/4.439 ID, thiếu 171, chỉ 287 ID khớp có tốc độ. Cần nguồn đo gốc 60 giây có thời gian và ánh xạ cảm biến, sau đó chạy lại toàn tuyến với Batch và M17 cùng hoạt động. Không nhân bản mẫu để lấp phút.
2. Trong 20 lần quan sát P0 chỉ thấy kết nối nội bộ MySQL và HDFS, chỉ số Hive bằng 0. Không thấy cấu hình liên quan trong 222 tác vụ, 326 dịch vụ và 3 DSN Windows. GO-MO đang tắt, thiếu nhật ký truy cập từ máy ngoài và xác nhận của chủ ứng dụng. Cần đối chiếu các ứng dụng, lịch đọc, quyền, schema và kết quả truy vấn trong một chu kỳ sử dụng thực trước chuyển tuyến.

## Thử riêng nguồn Fintraffic

Nguồn [Fintraffic / Digitraffic, trạm 101](https://www.digitraffic.fi/tieliikenne/lam/) ngày 01/02/2017. Lấy [CSV gốc](https://tie.digitraffic.fi/api/tms/v1/history/raw/lamraw_101_17_32.csv) vào tests/runtime/lab. fintraffic.py kiểm SHA trước khi gom theo phút từ 08h đến trước 11h EET, hai chiều, chỉ nhận faulty=0. Có 6.739, 4.577 và 3.269 lượt xe theo giờ. Quy đổi số xe/phút sang xe/giờ bằng cách nhân 60. Tốc độ lấy trung bình làm tròn, độ chiếm dụng để thiếu.

- Hai lượt đạt. Lượt cuối fi3.log chạy 27,559 giây. M13 tạo 180 sự kiện, Kafka riêng và M14 kiểm tra thứ tự, ID và 12 cửa sổ 15 phút. M16 ghi ORC từng phút vào HDFS. Hive/Tez khớp 3 giờ, mỗi giờ 60 sự kiện riêng biệt. M17 quan sát 3 phân vùng G02 khi tiến trình Batch còn chạy, lag 180 trước và sau khoảng chờ 8 giây, về 0 sau commit. Đây là phép kiểm tra thu gọn, commit do chương trình thử điều khiển. Không dùng để đo thông lượng thực địa.
- Một lần khởi động lại quá sớm bị chặn do cổng Kafka ở TIME_WAIT. Chờ giải phóng cổng trước khi chạy lại. Cảnh báo ngắt kết nối xuất hiện lúc đóng broker tạm sau khi đã đối chiếu.
- Không gắn trạm Phần Lan vào đồ thị Madrid. Chưa nghiệm thu W1, dự báo, API, toàn tuyến và M07 tự kích hoạt trên nguồn này. Vẫn cần quan sát thực 60 giây đúng mạng cảm biến Madrid.

## So khớp danh sách cảm biến Madrid

Đã đối chiếu SHA của best_model.pt với axis.json. Có 53.268 dòng cho 4.439 ID, 47.762 dòng N/0, 3.895 ID đủ 12 dòng N/0. Trong 3 mốc XML có 171 ID vắng ở cả ba. Hai thời kỳ khác nhau, không suy diễn cảm biến đã ngừng hoạt động.

[Kết quả năm lượt V2](../../benchmarks/README.md) · [Cách kiểm tra](README.md)
