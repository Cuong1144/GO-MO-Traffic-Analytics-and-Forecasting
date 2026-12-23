# P8 · Nghiệm thu rút gọn trên GO-MO-P0 ngày 20/12/2026

**Đạt 9/9 bước trên bản sao. Giữ V1 công bố. Chưa đủ điều kiện thu hồi đường cũ.** [Kế hoạch 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md#L147) · [Kết quả p8s2](../../tests/runtime/lambda2_a18/p8s2/audit.json) · [Hướng dẫn tái lập](README.md)

## Phạm vi và cách kiểm tra

- [Đầu vào](../../tests/runtime/lambda2_a18/p8s2/host.json) đạt 8/8 nhóm. Dùng lại mẫu M17 của T06-B trong 3.598,50 giây, 218 mẫu, cách nhau tối đa 23,58 giây. T06-A kiểm tra qua ngày theo thời gian sự kiện. T06-C kiểm tra phục hồi. P7 kiểm tra luồng W1, lịch bù, lịch sử và quay lui. Đại diện HTTP tải đơn và đôi lấy từ p6dh2. Không cộng các khoảng thời gian độc lập.
- Phiên thăm dò p8s1 có cảnh báo client thử kết nối lại khi đóng broker riêng. Đã điều chỉnh thứ tự giải phóng client và khởi động nóng bộ điều phối trước phép đo chính. Chỉ dùng **p8s2** cho bảng dưới. Phiên chính mất khoảng 128 giây từ đầu bước đầu tới cuối bước cuối, không tính thời gian tiền kiểm. Kafka tạm có một lượt thử lại khi cấp ID trong lúc khởi động. Các lượt đo đều đủ xác nhận.
- Chín bước gồm tiền kiểm bản sao, Kafka, ORC, năm cấu hình tài nguyên và phục hồi. Trong 28 lần kiểm tra mới, hai API trả đủ 21 + 24 vị trí M17, lag bằng 0, không cảnh báo. Trước và sau từng bước, 21 PID, cấu hình đọc, offset, checksum phút và ID dự báo giữ nguyên. Không suy ra tính sẵn sàng giữa hai lần lấy mẫu.
- Đã kiểm tra lại 248 tệp gốc và bản sao. Kích thước và mốc sửa VHDX gốc giữ nguyên. GO-MO vẫn dừng, chỉ GO-MO-P0 chạy. Kiểm tra cuối lúc 11 giờ 43 phút giờ Việt Nam cho thấy Kafka 9092, M11 8767, API 18767 và M17 V2 giữ PID, không khởi động lại. Cổng 39092, 39093 và 28770 đã đóng. Dữ liệu thử được giữ riêng, khoảng 140 MiB mỗi phiên trên Linux.
- [84 kiểm thử hồi quy](../../tests/runtime/lambda2_a18/p8s2/regression-markers.log) đều đạt, gồm các ca từ chối sai cấu hình, mất xác nhận, trôi trạng thái, thiếu bước phục hồi, thiếu tác vụ Oozie và mốc đổi giờ Madrid.

## M13 và nén

[Chi tiết Kafka](../../tests/runtime/lambda2_a18/p8s2/kafka.json) · [Bộ đo](transport.py)

Mỗi lượt dùng hàm publish của M13 đã ghim, broker KRaft riêng và ba partition mới. Cùng 3 phút đầu của nguồn mô phỏng T01, gồm 13.317 khóa và 4.439 bản phát lại. Cả 124.292 bản tin của 7 lượt đều được xác nhận và đọc lại đúng byte, thứ tự khóa, preview và kết quả W1. Từng lượt có 6.060, 6.060 và 5.636 bản theo partition. Đây là đọc lại từ log Kafka riêng, không ghi kho Raw đang phục vụ.

| Lượt | Giới hạn lô | Nén | Bản/giây | P95 xác nhận (ms) | Byte log | Từ gửi đến xong 3 W1 (s) |
|---|---:|---|---:|---:|---:|---:|
| A | 10.000 | Không | 7.046 | 1.599,23 | 9.043.423 | 4,27 |
| B | 32 | Không | 5.126 | 1.769,45 | 9.052.987 | 5,03 |
| A | 10.000 | Không | 17.771 | 512,15 | 9.039.468 | 2,66 |
| B | 64 | Không | 13.073 | 595,50 | 9.036.293 | 2,97 |
| A | 10.000 | Không | 15.797 | 498,61 | 9.038.239 | 2,65 |
| B | 10.000 | LZ4 | 14.578 | 593,38 | 1.457.634 | 2,76 |
| A | 10.000 | Không | 15.814 | 508,83 | 9.039.373 | 2,66 |

Giới hạn lô là trần thử, kích thước thực có thể nhỏ hơn. P95 của 21 lần ghi W1 từ khi đủ mẫu là 43,66 ms. Tổng 5,03 giây của lượt 32 gồm cả gửi và đọc bù ba phút. Ca sensor riêng xác nhận 192/192 bản qua ba lượt, flush từng bản và lần cuối. Mẫu này không mô phỏng thời gian chờ stdin ngoài thực địa.

**Giữ nguyên producer.** Hai lô nhỏ chưa cho thấy lợi ích. LZ4 giảm 83,87% byte log so với trung bình hai lượt liền kề, nhưng P95 xác nhận cao hơn và tốc độ gửi thấp hơn cả hai. Mẫu ngắn, tải nền và khởi động còn gây dao động. Cần lặp trên dữ liệu đại diện dài hơn trước khi đề nghị đổi cấu hình.

## ORC và tài nguyên

[Kiểm tra HDFS](../../tests/runtime/lambda2_a18/p8s2/orc.json) xác minh ba marker và manifest, checksum tệp, schema, Snappy, mỗi giờ đủ 4.439 sensor và 17.756 khóa. Cả ba chỉ có một tệp mỗi giờ, tổng 3.302.872 byte. Bỏ qua gộp, giữ nguyên partition và marker.

Các cgroup tạm áp dụng cho tiến trình thử và API phụ. Chế độ xem đo tới câu trả lời HTTP đầu tiên. Cột W1 đo thêm chi phí dựng worker và ghi một phút. Batch đọc lại nguồn, chạy mô hình và đối chiếu ORC. RSS chỉ tính tiến trình worker. [Số liệu gốc](../../tests/runtime/lambda2_a18/p8s2/r0.json) gồm cả CPU, I/O, số liệu API riêng và thời gian lấy khóa ghi SQLite.

| Lượt | CPU theo một lõi | RAM (MiB) | Xem (s) | W1 (s) | Batch (s) | RSS đỉnh (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| r0 | 100% | 1.024 | 3,965 | 3,305 | 1,660 | 448,0 |
| [r1](../../tests/runtime/lambda2_a18/p8s2/r1.json) | 65% | 1.024 | 5,449 | 3,031 | 2,180 | 462,3 |
| [r2](../../tests/runtime/lambda2_a18/p8s2/r2.json) | 100% | 1.024 | 3,762 | 2,060 | 1,368 | 448,4 |
| [r3](../../tests/runtime/lambda2_a18/p8s2/r3.json) | 100% | 768 | 3,655 | 2,283 | 1,466 | 446,2 |
| [r4](../../tests/runtime/lambda2_a18/p8s2/r4.json) | 100% | 1.024 | 3,791 | 2,440 | 1,550 | 482,3 |

Cả năm lượt có cùng phiên bản W1, 4.439 khóa và 53.268 điểm Batch mỗi lượt, không sai lệch, 15 lần đọc HTTP thành công và không có OOM. Lấy khóa SQLite riêng với BEGIN IMMEDIATE tối đa 0,451 ms, không đại diện cho tranh chấp MySQL. Mức 65% làm thời gian mở API và Batch tăng so với hai đối chứng kề. Mức 768 MiB qua bài ngắn, chưa chứng minh dư địa khi tải kéo dài. Giữ nguyên hạn mức vận hành.

## Phục hồi, trạng thái và phụ thuộc

[Biên bản phục hồi](../../tests/runtime/lambda2_a18/p8s2/finish.json) · [Kiểm kê lịch](../../tests/runtime/lambda2_a18/p8s2/coordinator.json) · [Lịch Windows](../../tests/runtime/lambda2_a18/p8s2/tasks.json)

- Sao lưu SQLite từ p6sc1, mở lại và kiểm tra trong 2,20 giây. Khớp 288.535 khóa, 65 phút, 65 cửa sổ, 4.440 tổng, ba offset và dự báo lịch sử. Phát lại sau mất ACK không tăng tổng. Từ chối checksum xung đột và mẫu tới sau khi đóng cửa sổ.
- Dựng lại sổ P7 trong SQLite riêng, từ chối chuyển khi còn việc dở. Mở lại từ bản sao ở thế hệ 7, quay về V1 theo thứ tự M07 → G01 → M03 → Batch-M08 → G07 → G06 → W1. Giữ đủ bảy checkpoint. Đây là phát lại bằng chứng, không dừng bộ lập lịch thật.
- Mô phỏng 75 trường hợp hết hạn. Giữ 74 trường hợp, một trường hợp tạm đủ điều kiện xem xét thủ công, không xóa dữ liệu. Giữ một worker mỗi nhóm G02–G05. G02–G04 còn cần chuyển trạng thái theo partition, kiểm thử rebalance giữa giao dịch và điều chỉnh kiểm tra M00. G05 giữ toàn trục sensor.
- Kiểm kê 372 tệp. Flume, Sqoop, Pig và Oozie lần lượt được nhắc trong 25, 24, 35 và 44 tệp, có giao nhau. [Các điểm phụ thuộc](NGHIEM_THU.md) gồm M02/G01, M03/M07, M06/M08 và M00/M10/M11. Không thấy khớp tên trong 220 tác vụ Windows, 13 tệp cron và danh sách timer theo bộ lọc. Chưa loại trừ lịch gọi gián tiếp hoặc khách đọc ngoài dự án.
- **Giữ Oozie.** Lịch gomo-quarter-hour có thời điểm kết thúc 14/12/2026 lúc 15 giờ 30 UTC nhưng vẫn báo RUNNING. Trong 90 tác vụ trả về, 84 TIMEDOUT, 4 WAITING có khai báo thiếu đầu vào, 2 SUCCEEDED. Không kích hoạt lại, hủy hay sửa lịch.
- [Đối chiếu từng tác vụ với HDFS](../../tests/runtime/lambda2_a18/p8s2/markers.json) theo [coordinator M07](../../M07/coordinator.xml) và [quy tắc đường dẫn](../../M07/ready.py). Cả 84 lượt quá hạn trỏ tới 21 giờ riêng và bốn lượt chờ cùng trỏ tới 12 giờ UTC ngày 13/12, tức 13 giờ Madrid. Cả 88 đường dẫn phụ thuộc được Oozie báo thiếu đều khớp giờ tính lại. Tại thời điểm kiểm tra, 22 giờ đó đều thiếu cả _READY và traffic-flume.csv. Hai lượt thành công dùng chung giờ 14 UTC ngày 12/12 có đủ cả hai tệp, phù hợp [bài thử M07](../../M07/README.md#L79). Đây là lịch cũ trên bản sao, chưa có căn cứ coi 22 giờ này là mất dữ liệu vận hành. Không tạo marker, không tự chạy bù.

## Việc còn lại trước quyết định vận hành

| Phụ trách theo chức năng | Việc cần xác minh | Mốc xét lại |
|---|---|---|
| M07 và G01 | Xác nhận 22 giờ thiếu có nằm trong phạm vi nạp dự kiến. Chỉ bù theo giờ đã xác minh nguồn và chưa công bố, tránh phát lại theo từng tick 15 phút | Trước khi đổi lịch hoặc thu hồi Oozie |
| M02, M03, M06, M08 và nhóm vận hành | Chuyển hoặc giữ tương thích các điểm gọi còn lại, kiểm kê khách đọc ngoài dự án và chứng minh phục hồi từng khối | Trước khi tắt từng công cụ, Oozie sau cùng |
| M13 và M17 | Lặp đo nén với tải đại diện, đo tốc độ đến, đọc bù, tuổi và byte giữ lại từng partition. Lag bằng 0 chưa đủ suy ra biên an toàn cho 45 vị trí | Trước khi tối ưu hoặc dừng đọc |
| Vận hành | Đủ bảy ngày theo dõi sau chuyển thật, có tải cao, qua ngày Madrid và dự phòng đã xác minh | Trước khi xem xét thu hồi thật |

Các vai trò là đề xuất phân công. Phiên này không chứng nhận độ bền bảy ngày, chuyển quyền công bố, mở rộng worker, gỡ hạ tầng hoặc xóa vật lý.
