# Nghiệm thu Lambda 2.0 trên LAB ngày 23/12/2026

> Cập nhật 24/12/2026 · [Lượt e2e4355](../../PHAN_RA_KIEN_TRUC_GO_MO.md#kafka-tests) đã xác minh khởi động nguội V2 sau khi gỡ P0. Phần còn lại ghi nhận các thử nghiệm trước đó.

**Dự án cá nhân đã đạt nghiệm thu V2** theo [biên bản e2e8905](../../V2_CA_NHAN.md). HOLD trong các ghi chú lịch sử bên dưới chỉ áp dụng cho vận hành thực tế. Các phép thử dưới đây dùng bản cơ sở 2469229 và công cụ trong thư mục này. Biên nhận thô ở tests/runtime/lab trên máy thử.

## Khởi động và phục hồi

LAB dùng Ubuntu 22.04, đĩa riêng và mạng r1isolated chỉ có loopback. Máy dùng chung nhân và RAM WSL2, nhận phần mềm và danh mục P2 đã kiểm SHA từ P0. Đã kiểm tra 13 unit gồm HDFS, YARN, HistoryServer, MySQL, Hive Metastore, HiveServer2, Kafka và bốn unit P8. Chưa xác nhận cài đặt độc lập chỉ từ Git.

Khi bật lại API, tên unit đọc cũ gây lỗi 503. Sau khi áp dụng reader_slots.py riêng trên LAB, restart_check.sh kiểm tra trước và sau một lần restart. Mỗi lần có đúng một reader, cùng mã dự báo, 53.268 điểm và 3 giờ khớp. Cần đưa sửa đổi qua quy trình đóng gói và nghiệm thu lại trước khi áp dụng ngoài LAB.

## Tải và Batch

- e2e3955 chạy tăng tốc 180 phút mô phỏng × 4.439 cảm biến. Kafka xác nhận 799.020 bản ghi, HDFS có 88 tệp thô. M07 chạy 4 tác vụ, M08 đối chiếu Hive/Tez khớp 3 giờ. M17 có 97 mẫu, 14 mẫu khi Batch chạy, theo dõi 24 vị trí V2, lag cuối bằng 0. API p95 đạt 26,96 ms trên 30 lần gọi.
- hive2.log dùng 53.016 dòng Madrid ngày 02/01/2022, chu kỳ 15 phút. Lượt đầu dừng do ngưỡng RAM. Lượt đạt tạm dừng timer, API, HistoryServer và broker thường trực của LAB, dùng KRaft riêng. Đã bật lại các unit sau thử. Trong 58,694 giây, Hive/Tez khớp 17.672 dòng mỗi giờ trong 3 giờ. M17 lấy 12 mẫu trên 45 vị trí, 8 vị trí trống, lag từ 53.016 trong Batch về 0. Hai bộ nhóm chạy tuần tự cùng mã, khớp lưới dự báo và ID khi cố định thời điểm. Chưa chứng minh hai phiên bản độc lập chạy song song.

## Hai điều kiện ngoài phạm vi cá nhân

1. [Nguồn Madrid](https://informo.madrid.es/informo/tmadrid/pm.xml) trả 12/12 mẫu hợp lệ khi đọc mỗi 60 giây nhưng chỉ có 3 mốc, cách nhau 300 giây. Khớp 4.268/4.439 ID, thiếu 171, chỉ 287 ID khớp có tốc độ. Cần nguồn đo gốc 60 giây có thời gian và ánh xạ cảm biến, sau đó chạy lại toàn tuyến với Batch và M17 cùng hoạt động. Không nhân bản mẫu để lấp phút.
2. Trong 20 lần quan sát P0 chỉ thấy kết nối nội bộ MySQL và HDFS, chỉ số Hive bằng 0. Không thấy cấu hình liên quan trong 222 tác vụ, 326 dịch vụ và 3 DSN Windows. GO-MO đang tắt, thiếu nhật ký truy cập từ máy ngoài và xác nhận của chủ ứng dụng. Cần đối chiếu các ứng dụng, lịch đọc, quyền, schema và kết quả truy vấn trong một chu kỳ sử dụng thực trước chuyển tuyến.

Sau khi dừng riêng LAB, P0 giữ nguyên PID worker, feed và API, số lần tự khởi động lại bằng 0, hàng đợi và dự báo không đổi. 45/45 vị trí Kafka giữ nguyên offset và lag bằng 0 giữa hai lần kiểm tra cách nhau khoảng 426 giây.

## Bổ sung thử tải từng phút từ Fintraffic

Nguồn [Fintraffic / Digitraffic, trạm 101](https://www.digitraffic.fi/tieliikenne/lam/) ngày 01/02/2017. Lấy [CSV gốc](https://tie.digitraffic.fi/api/tms/v1/history/raw/lamraw_101_17_32.csv) vào tests/runtime/lab. fintraffic.py kiểm SHA trước khi gom theo phút từ 08h đến trước 11h EET, hai chiều, chỉ nhận faulty=0. Có 6.739, 4.577 và 3.269 lượt xe theo giờ. Quy đổi số xe/phút sang xe/giờ bằng cách nhân 60. Tốc độ lấy trung bình làm tròn, độ chiếm dụng để thiếu.

- Hai lượt đạt. Lượt cuối fi3.log chạy 27,559 giây. M13 tạo 180 sự kiện, Kafka riêng và M14 kiểm tra thứ tự, ID và 12 cửa sổ 15 phút. M16 ghi ORC từng phút vào HDFS. Hive/Tez khớp 3 giờ, mỗi giờ 60 sự kiện riêng biệt. M17 quan sát 3 phân vùng G02 khi tiến trình Batch còn chạy, lag 180 trước và sau khoảng chờ 8 giây, về 0 sau commit. Đây là phép kiểm tra thu gọn, commit do chương trình thử điều khiển. Không dùng để đo thông lượng thực địa.
- Một lần khởi động lại quá sớm bị chặn do cổng Kafka ở TIME_WAIT. Chờ giải phóng cổng trước khi chạy lại. Cảnh báo ngắt kết nối xuất hiện lúc đóng broker tạm sau khi đã đối chiếu.
- Không gắn trạm Phần Lan vào đồ thị Madrid. Chưa nghiệm thu W1, dự báo, API, toàn tuyến và M07 tự kích hoạt trên nguồn này. Vẫn cần quan sát thực 60 giây đúng mạng cảm biến Madrid.
- P0 ghi nhận 665 dòng kiểm toán Hive Metastore từ 14h46 đến 22h58 đều là loopback. Kafka có 30 nhóm, không có thành viên tại thời điểm lấy mẫu. Các cổng 10000, 10002, 19083 lắng nghe wildcard trong WSL. Chưa có nhật ký đầu vào HiveServer2 và proxy để nhận diện người đọc phía sau dịch vụ trung gian. Giữ HOLD.

Để chạy lại, dùng send.py đưa fintraffic.py và hive_batch.py vào /root của LAB đã dựng, chép CSV gốc vào /root/lamraw_101_17_32.csv. Trong LAB dưới root chạy các lệnh sau sau khi HiveServer2 sẵn sàng.

```bash
test "$WSL_DISTRO_NAME" = GO-MO-R1-LAB || exit 1
sed 's/paired.py/fintraffic.py/' /root/pair.sh >/root/fi.sh
systemd-run --setenv=WSL_DISTRO_NAME="$WSL_DISTRO_NAME" --wait --pipe --collect -p NetworkNamespacePath=/run/netns/r1isolated -p PrivateTmp=yes -p Nice=10 -p RuntimeMaxSec=280 bash /root/fi.sh
```

## Đối chiếu trục Madrid, 23/12/2026

Trích cửa sổ giờ Madrid và đối chiếu với các XML đã lưu từ samples.py bằng PowerShell 7.

```powershell
rg --threads 1 --no-filename ',2022-05-10 (08|09|10):' data/traffic_data_2022.csv > tests/runtime/lab/may3.csv
python -B tests/cleanlab/madrid_axis.py
```

Đã đối chiếu SHA của best_model.pt với axis.json. Có 53.268 dòng cho 4.439 ID, 47.762 dòng N/0, 3.895 ID đủ 12 dòng N/0. Trong 3 mốc XML có 171 ID vắng ở cả ba. Hai thời kỳ khác nhau, không suy diễn cảm biến đã ngừng hoạt động.

Lượt 23h05 trên P0 ghi nhận 671 dòng Hive Metastore đều loopback, 30 nhóm Kafka không có thành viên, 45 vị trí giữ nguyên và lag bằng 0. Mở rộng kiểm kê Windows thêm 10002, 19083, 19870, không thấy kết nối phù hợp. Ba cấu hình tường lửa Windows đều tắt ghi kết nối cho phép. M11 và gateway P8 bỏ qua log_message. Không thay cấu hình. Cần nhật ký phía ứng dụng hoặc proxy có thời gian, ứng dụng, điểm truy cập và kết quả truy vấn đã ẩn danh, kèm xác nhận lịch đọc từ chủ ứng dụng. Chưa có nguồn đủ điều kiện chạy lại toàn tuyến.
