# GO-MO · Nghiệm thu cùng nguồn ngày 15/12/2026

**Đạt cả bốn điều kiện của mục 07.** Luồng `sim_e2e_20261215` dùng số đo mô phỏng M13 với 4.439 ID lấy từ checkpoint thật. Các dịch vụ Kafka, Flume, HDFS, Hive, Pig, Oozie, M10 và M11 chạy trên GO-MO. Dữ liệu bao phủ 10:00–12:59 ngày 08/01/2022 theo Madrid (UTC+1), không qua mốc đổi giờ. Tốc độ phát đặt bằng 45 lần thời gian sự kiện.

[M11 theo luồng](http://localhost:8767/?stream=sim_e2e_20261215) · [Bảng liên kết từng giờ](runtime/e2e_20261215/lineage.json) · [Giao diện cuối trong Chrome](runtime/e2e_20261215/dashboard-final.txt) · [Kết quả kiểm tra](runtime/e2e_20261215/final.log)

## Nguồn và nhánh trực tiếp

[M13](runtime/e2e_20261215/publish.json) nhận ACK 272.700, 272.700 và 253.620 bản tin ở ba partition. Tổng 799.020 khóa duy nhất bằng 180 phút × 4.439 cảm biến. [G03](runtime/e2e_20261215/live.json) ghi 180 lô W1 và [G04](runtime/e2e_20261215/live-latency.json) chốt 12 mốc W2. Đã kiểm tra riêng từng ID có đủ 180 phút trong cả hai kho.

[G05](runtime/e2e_20261215/w3.json) tích lũy từ 1 tới 12 mốc, giữ [ngưỡng độ phủ 80%](runtime/e2e_20261215/g05-service.txt) và đạt 100%. G06 và G07 nhận 28 bản tin giao thức mỗi nhóm để ghép đúng **một** lượt `93958aa7c90defaeb791eb5354f68fef5514f621c34efeeb3f7454b1d784d07f`. Mỗi cặp ID và thời hạn có cùng hai giá trị dự báo trên SQLite phục vụ M11 và ORC của G07. [Manifest M15](runtime/e2e_20261215/m15.json) ghi đủ 53.268 dòng.

## Nhánh Hadoop và đối chiếu

Coordinator lịch sử `0000006-261215200337964-oozie-gomo-C` chạy `v17-m10` với tùy chọn `--hourly-replay --start 2022-01-08T10:00Z --end 2022-01-08T12:01Z`. Ba tick đã chờ trước khi có dữ liệu. [Flume và M02](runtime/e2e_20261215/flume.log) nhận ba lô mới, mỗi lô 266.340 khóa phút tổng hợp thành 17.756 dòng. Dấu UTC tương ứng 09:00, 10:00 và 11:00 kích hoạt các workflow tuần tự. Lịch thường trực giữ nguyên. M09 tắt.

| Giờ Madrid | Workflow thành công | Phiên bản Clean (8 ký tự đầu) | Dự báo M10 | Lượt xe ước tính trực tiếp | M08 | Chênh lệch |
|---|---|---|---|---:|---:|---:|
| 10:00 | [0000007-261215200337964-oozie-gomo-W](runtime/e2e_20261215/tick1.json) | 7c075bad | [10:45](runtime/e2e_20261215/m10-1.json) | 5.768.303,5 | 5.768.303,5 | 0 |
| 11:00 | [0000008-261215200337964-oozie-gomo-W](runtime/e2e_20261215/tick2.json) | ef824e65 | [11:45](runtime/e2e_20261215/m10-2.json) | 5.767.763,5 | 5.767.763,5 | 0 |
| 12:00 | [0000009-261215200337964-oozie-gomo-W](runtime/e2e_20261215/tick3.json) | b95310f7 | [12:45](runtime/e2e_20261215/m10-3.json) | 5.768.453,5 | 5.768.453,5 | 0 |

M11 tự nhận bản lưu M08 qua WebHDFS. [Sau giờ thứ nhất](runtime/e2e_20261215/dashboard-hour1.txt) có một dòng đối chiếu. Bản lưu cuối tích lũy ba giờ, thay thế số liệu cùng phiên bản nguồn mà không cộng lặp. Cả ba giờ có đủ 60/60 phút, cùng đơn vị, chính sách chất lượng và checksum nguồn. Mỗi lượt M10 dùng đúng Clean của workflow vừa xác minh, lần lượt có một, hai và ba giờ lịch sử. Tại 12:45, [ORC M10 và M15](runtime/e2e_20261215/same-origin.json) cùng SHA-256 `e38424873d46f8b1ccd7edfa4b041d61ceca9011ae7e2a4865b38e1ed4e1662b`. Mã lượt khác nhau vì định danh nguồn đầu vào khác nhau.

## Đọc bù và phát lại

G03 [gặp khóa SQLite](runtime/e2e_20261215/g03-error.log) khi một giao dịch khác ghi trong lúc còn con trỏ đọc. Đã sửa để đọc hết mỗi lô trước khi ghi, khởi động lại riêng G03 và đọc bù từ offset bền vững. G01 dùng WebHDFS ghi tệp tạm rồi đổi tên và đọc lại. G03/G04 chờ đủ tập ID cho từng phút của [lưới đã đăng ký](runtime/e2e_20261215/grid.log), kể cả phút cuối.

[Phát lại 10:00](runtime/e2e_20261215/replay.json) gửi thêm 4.439 bản tin. G01/G02 nhận 803.459 bản tin kể cả lần phát lại. G03/G04 giữ 799.020, G05 giữ 53.268, G06/G07 giữ 28 mỗi nhóm. [Trước](runtime/e2e_20261215/live.json) và [sau](runtime/e2e_20261215/repeat.json) có cùng tổng ngày, checksum W1, phiên bản W3, mã lượt và ba biên nhận. Mẫu thô M13 trên dashboard sau lần phát lại chỉ đếm ACK của lần gửi cuối.

[M17](runtime/e2e_20261215/m17-summary.json) ghi độ trễ G01 theo tệp, G02 theo bản tin cuối mỗi partition, G03–G05 theo cửa sổ và G06/G07 theo lần công bố. Trong lúc đọc bù có cảnh báo tạm thời `unknown_age` khi chưa xác định được tuổi bản tin. Không phát hiện khoảng mất offset. Cả 21 vị trí cuối có lag 0, số bản tin xử lý bằng chênh lệch offset, không tăng bộ đếm lỗi hoặc đến muộn. [Cụm](runtime/e2e_20261215/stack-final.json) sẵn sàng sau khi trả G01 về cấu hình ban đầu.

## Kiểm tra lại

[57 kiểm thử](runtime/e2e_20261215/unit.log) đã đạt. [Bộ kiểm tra](check_full_pipeline.py) đọc dữ liệu thật, không gửi lại lô. Chạy trong GO-MO với tài khoản `gomo` tại thư mục gốc khi các offset và dữ liệu phục vụ vẫn thuộc đợt này. Nếu có luồng mới, so sánh trực tiếp các tệp đã lưu vì bộ đếm Kafka toàn cụm đã thay đổi.

```bash
source M00/env.sh
export PYTHONPATH=.:tests:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages
/opt/gomo/recovery/current/bin/python -B tests/check_full_pipeline.py tests/runtime/e2e_20261215 final
```

Thư mục `tests/runtime/` được Git bỏ qua. Bản ZIP minh chứng giữ cấu trúc tương đối để mở các liên kết sau khi giải nén. Không đóng gói kho Kafka, SQLite hoặc dữ liệu gốc trên HDFS.

