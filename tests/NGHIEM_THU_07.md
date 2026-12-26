# GO-MO · Nghiệm thu cùng nguồn ngày 15/12/2026

**Đạt cả bốn điều kiện của mục 07.** Luồng `sim_e2e_20261215` dùng số đo mô phỏng M13 với 4.439 ID lấy từ checkpoint thật. Các dịch vụ Kafka, Flume, HDFS, Hive, Pig, Oozie, M10 và M11 chạy trên GO-MO. Dữ liệu bao phủ 10:00–12:59 ngày 08/01/2022 theo Madrid (UTC+1), không qua mốc đổi giờ. Tốc độ phát đặt bằng 45 lần thời gian sự kiện.

M13 nhận ACK 272.700, 272.700 và 253.620 bản tin ở ba partition. Tổng 799.020 khóa duy nhất bằng 180 phút × 4.439 cảm biến. G03 ghi 180 lô W1 và G04 chốt 12 mốc W2. Đã kiểm tra riêng từng ID có đủ 180 phút trong cả hai kho.

G05 tích lũy từ 1 tới 12 mốc, giữ ngưỡng độ phủ 80% và đạt 100%. G06 và G07 nhận 28 bản tin giao thức mỗi nhóm để ghép đúng **một** lượt `93958aa7c90defaeb791eb5354f68fef5514f621c34efeeb3f7454b1d784d07f`. Mỗi cặp ID và thời hạn có cùng hai giá trị dự báo trên SQLite phục vụ M11 và ORC của G07. Manifest M15 ghi đủ 53.268 dòng.

## Kết quả theo giờ

| Giờ Madrid | Workflow thành công | Phiên bản Clean (8 ký tự đầu) | Dự báo M10 | Lượt xe ước tính trực tiếp | M08 | Chênh lệch |
|---|---|---|---|---:|---:|---:|
| 10:00 | 0000007-261215200337964-oozie-gomo-W | 7c075bad | 10:45 | 5.768.303,5 | 5.768.303,5 | 0 |
| 11:00 | 0000008-261215200337964-oozie-gomo-W | ef824e65 | 11:45 | 5.767.763,5 | 5.767.763,5 | 0 |
| 12:00 | 0000009-261215200337964-oozie-gomo-W | b95310f7 | 12:45 | 5.768.453,5 | 5.768.453,5 | 0 |

M11 tự nhận bản lưu M08 qua WebHDFS. Sau giờ thứ nhất có một dòng đối chiếu. Bản lưu cuối tích lũy ba giờ, thay thế số liệu cùng phiên bản nguồn mà không cộng lặp. Cả ba giờ có đủ 60/60 phút, cùng đơn vị, chính sách chất lượng và checksum nguồn. Mỗi lượt M10 dùng đúng Clean của workflow vừa xác minh, lần lượt có một, hai và ba giờ lịch sử. Tại 12:45, ORC M10 và M15 cùng SHA-256 `e38424873d46f8b1ccd7edfa4b041d61ceca9011ae7e2a4865b38e1ed4e1662b`. Mã lượt khác nhau vì định danh nguồn đầu vào khác nhau.

## Đọc bù và phát lại

G03 gặp khóa SQLite khi một giao dịch khác ghi trong lúc còn con trỏ đọc. Đã sửa để đọc hết mỗi lô trước khi ghi, khởi động lại riêng G03 và đọc bù từ offset bền vững. G01 dùng WebHDFS ghi tệp tạm rồi đổi tên và đọc lại. G03/G04 chờ đủ tập ID cho từng phút của lưới đã đăng ký, kể cả phút cuối.

Phát lại 10:00 gửi thêm 4.439 bản tin. G01/G02 nhận 803.459 bản tin kể cả lần phát lại. G03/G04 giữ 799.020, G05 giữ 53.268, G06/G07 giữ 28 mỗi nhóm. Trước và sau có cùng tổng ngày, checksum W1, phiên bản W3, mã lượt và ba biên nhận. Mẫu thô M13 trên dashboard sau lần phát lại chỉ đếm ACK của lần gửi cuối.

[Kiểm tra toàn tuyến](check_go_mo_e2e.py) · [Kiểm tra kết quả M08 và M11](check_m08_m11.py). Nhật ký của `sim_e2e_20261215` nằm ngoài Git.
