# Lambda 2.0 · Nghiệm thu M03, M07 và M17 trên GO-MO-P0

**Ngày 20/12/2026 · e2e2 · Đạt chức năng rút gọn · Giữ nguyên V1**

[Biên bản tổng](../../../tests/runtime/lambda2_a18/e2e2/audit.json) · [Ảnh Dashboard](../../../tests/runtime/lambda2_a18/e2e2/web-6853e51a/dashboard.png) · [API thực tế](../../../tests/runtime/lambda2_a18/e2e2/web-6853e51a/status.json) · [121 kiểm thử hồi quy](../../../tests/runtime/lambda2_a18/e2e2/regression.log)

## Điều kiện đóng P8

| Phạm vi | Kết luận và điều kiện còn lại |
|---|---|
| Tuyến dữ liệu V2 trên bản sao | Đã chạy từ M13 đến Chrome mà không gọi Flume, Sqoop, Pig hay nộp lịch Oozie. Có dùng lại thư viện và dữ liệu chuẩn của dự án. |
| Vận hành thường trực | Đã thử timer và giám sát thật trong phiên có giới hạn. Cần đóng gói các thư viện dùng chung, cấu hình dịch vụ, lịch lặp theo nguồn và thư mục trạng thái bền cho bản triển khai. Kiểm tra khởi động lại, mã phiên bản mới, định tuyến, năng lực đọc bù dưới tải và phục hồi trên đúng bản chuyển. |
| Khách đọc và quyền ghi | Đối chiếu [các điểm gọi V1](../inventory.py), tác vụ dở, khách ngoài dự án, webhook, lịch hệ thống và chủ sở hữu từng đầu ra trước khi ngừng tuyến cũ. Không thể suy ra không còn khách sử dụng từ một lần kiểm tra khi GO-MO gốc tắt. |
| Hai tuyến và quay lui | Lần này đo trực tiếp 8 × 3 = 24 vị trí của V2. Giữ riêng [bằng chứng trước của P6–P8](../NGHIEM_THU_RUT_GON.md). Trước chuyển thật cần kiểm tra lại các bài bị ảnh hưởng trên bản dự kiến chuyển, gồm giám sát 45 vị trí hai tuyến, tải API, mốc qua ngày, chuyển từng chức năng và thử quay lui theo P7. |
| Thu hồi V1 | Chỉ sau khi được phê duyệt chuyển thật, theo dõi ít nhất 7 ngày gồm tải cao và qua ngày. Đợi hết việc dở, sao lưu trạng thái, kiểm tra khôi phục từ Raw và snapshot. Ngừng kích hoạt từng khối, giữ đường quay lui. Flume sau khi G08 đủ chức năng, Sqoop sau M03, Pig sau khi Hive đủ báo cáo, Oozie sau cùng khi M07 chạy bù được. Xóa lịch sử và gỡ vật lý là quyết định riêng. |

## Đường dữ liệu đã chạy

Luồng `sim_e2e2_92033178` phát nhanh ba giờ mô phỏng từ 10 giờ đến hết 12 giờ ngày 10/01/2022 theo giờ Madrid. Bài thử theo chặng có các nhóm đọc và mốc ghi nhận Kafka thực. Trong khoảng từ mốc đầu đến bước kiểm tra 12 mất 18 phút 30 giây đồng hồ. Phiên không yêu cầu chạy bù 22 giờ lịch sử.

| Điểm kiểm tra | Kết quả |
|---|---|
| [M03](../../../tests/runtime/lambda2_a18/e2e2/m03.json) | [Bộ nhập](sensors.py) lấy trực tiếp CSV và hồ sơ M01, lưu snapshot theo nội dung, thử nạp lặp. 5.258 cảm biến, các thuộc tính, quy tắc hiệu lực và hash tệp khả năng đo khớp P2. Ghim danh mục cho 12 mốc, không đổi khi thử ghim lại bằng ID cũ. Danh mục cũ chỉ dùng đối chiếu. |
| [G01](../../../tests/runtime/lambda2_a18/e2e2/03-g01.json) | [Cấu hình thử](route.py) lưu 799.020 sự kiện Raw của 4.439 ID. Không kích hoạt chuyển tiếp G01 → M02 → Flume. [Đọc lại](../../../tests/runtime/lambda2_a18/e2e2/12-verify.json) 88 tệp HDFS khớp từng byte và offset. |
| [G02–G04](../../../tests/runtime/lambda2_a18/e2e2/g034.json) | G02 phát dữ liệu sạch lên Kafka. G03 và G04 đọc bằng nhóm riêng, đối chiếu hash ba partition trước khi dùng chung bản lưu nội bộ. [180 W1 và 12 khung W2](../../../tests/runtime/lambda2_a18/e2e2/04-speed.json), P95 cập nhật W1 khoảng 1,97 giây. |
| [G05–G08](../../../tests/runtime/lambda2_a18/e2e2/05-sinks.json) | Hai nhóm G05 và G08 nhận đủ 53.268 bản ghi W2 mỗi nhóm. Một lượt suy luận mất 851 ms. 28 phần dự báo, G06 và [G07](../../../tests/runtime/lambda2_a18/e2e2/06-g07.json) xác minh cùng 53.268 điểm. |
| [G08, Clean, Hive/Tez](../../../tests/runtime/lambda2_a18/e2e2/08-batch.json) | Bảy đầu ra, mỗi giờ đủ 17.756 khóa, chênh lệch lượt xe giữa hai nhánh bằng 0 ở cả ba giờ. Tổng ngày chỉ gồm ba giờ có dữ liệu. |
| [MySQL](../../../tests/runtime/lambda2_a18/e2e2/09-sql.json) và [HTTP](../../../tests/runtime/lambda2_a18/e2e2/10-api.json) | Đối chiếu từng dòng ở 14 bảng trước khi công bố thế hệ tạm. P95 là 24,15 ms từ 30 yêu cầu sau khi làm nóng bộ nhớ đệm. Chưa kết luận về tải sản xuất. |
| [Chrome](../../../tests/runtime/lambda2_a18/e2e2/web-6853e51a/browser.json) | Đổi cảm biến 1001 → 1002 → 1001. Kiểm tra 12 mốc toàn mạng, 12 mốc cá nhân và 3 hàng đối chiếu. Trên cùng trang, M17 tự chuyển mẫu 143 → 144, cả 8 nhóm hiện 0 / 0 / 0, M07 hiện đã xác minh. |

## M07 tự chạy bù và phục hồi

[Timer systemd](clock.py) đánh thức [bộ quét](timer.py) riêng của luồng. Điều kiện cấp việc là [biên nhận G08](../../../tests/runtime/lambda2_a18/e2e2/g08-ready.json) đã ghi bền. Trong bài này chủ động bật lịch muộn để tránh chạy hai truy vấn Hive nặng cùng lúc. Hàm cấp việc không kiểm tra dự báo G05–G07. Mỗi vị trí trong [sổ việc SQLite](ledger.py) có khóa luồng, phiên bản, thế hệ và kỳ. Dấu HDFS là căn cứ xác nhận đầu ra.

1. Lần đánh thức đầu nhận việc sau G08 khoảng 61 giây và tạo đúng bốn việc. Tiến trình con dừng có chủ đích với mã 75 sau khi ghi dấu kỳ đầu, trước khi xác nhận nội bộ.
2. Khoảng 9,5 giây sau khi phát hiện lỗi, lần đánh thức thứ hai tự chạy lại. Bốn việc đều hoàn thành. Dấu kỳ đầu giữ nguyên cả nội dung và thời điểm sửa. Kết quả SQL đã tính được dùng lại sau khi xác minh đầu vào.
3. Lần thứ ba kiểm tra bốn dấu, 0 việc lặp, 0 việc chờ. Đã ngừng đúng timer tạm. Xem [nhật ký ba lần](../../../tests/runtime/lambda2_a18/e2e2/ticks.jsonl), [sổ xác nhận](../../../tests/runtime/lambda2_a18/e2e2/schedule.json) và [vòng đời timer](../../../tests/runtime/lambda2_a18/e2e2/clock.json).

## M17 trong lúc chạy

[Nhật ký gốc](../../../tests/runtime/lambda2_a18/e2e2/m17.jsonl) có 147 mẫu trong 810,35 giây, khoảng cách lớn nhất 9,399 giây. Đã quan sát 180 cửa sổ G03, 12 ở G04, 12 ở G05 và trạng thái hai nơi nhận dự báo. Mỗi mẫu gồm 24 vị trí, offset đầu, offset đã ghi nhận, offset cuối, tồn đọng và thông tin giới hạn lưu. Đỉnh 1.598.040 là tổng tồn đọng theo nhóm, một sự kiện có thể được tính ở hai nhóm. Cuối phiên toàn bộ về 0. Nhóm dùng gán partition tường minh, nên Kafka có thể báo EMPTY giữa các lần đọc. Không dùng trạng thái thành viên này để kết luận lỗi hoặc thành công.

**Sai sót đo tuổi tồn đọng.** Khi nhiều nhóm có offset khác nhau trên một partition, lần chạy chính thiếu 63 giá trị tuổi. Giữ nguyên cảnh báo gốc. [Bài đối soát](../../../tests/runtime/lambda2_a18/e2e2/ages.json) lấy lại timestamp đúng partition và offset trên broker ban đầu, đối chiếu với thời điểm mẫu. [Bản sửa](live.py) tách từng vị trí đọc, bỏ gán cũ trước khi chuyển offset. [Bài kiểm tra riêng](../../../tests/runtime/lambda2_a18/e2e2/probe.json) dùng broker mới, 192 bản tin thử, ba mức tồn đọng và một lần đọc hết. Đo trực tiếp 72/72 tuổi có tồn đọng, không cần khôi phục. Không coi đây là chạy lại toàn bộ 799.020 sự kiện sau sửa.

## Cô lập và kiểm tra lại

GO-MO gốc tắt khi bắt đầu. 248 tệp gốc, dung lượng và thời điểm sửa VHDX giữ nguyên. Kafka, NameNode, DataNode, MySQL và Oozie chung trên bản sao giữ PID và không khởi động lại. Hai API chung vẫn tắt. Hash cấu hình đọc không đổi. Đã đóng broker riêng, MySQL tạm, API 28879 và timer thử. Giữ dữ liệu kiểm toán trong `/var/lib/gomo/v2/e2e2` khoảng 2,9 GiB, HDFS `/gomo/v2/e2e2_92033178` và Hive `gomo_e2e2_92033178`.

Phần dùng lại gồm môi trường M00, hàm Python kiểm tra và ghi WebHDFS, logic M14–M16, bộ chuyển đổi hợp đồng G05, mô hình, phép đối chiếu M08, HTML và logic M11, thư viện M17. Các điểm gọi công cụ cũ ở V1 vẫn được giữ để vận hành và quay lui. Không thay mã V1, bật dịch vụ thường trực hoặc chuyển người đọc thật.

Từ gốc dự án, kiểm tra ngoại tuyến bằng các lệnh sau.

```powershell
python -B -m lambda2.p8.e2e.review e2e2
python -B -m unittest -v lambda2.p8.e2e.test_live lambda2.p8.e2e.test_review
```

[Trình chạy PowerShell](rehearse.ps1) gom các lệnh đã chạy theo chặng. Ví dụ chạy mới khi GO-MO-P0 đang mở và sẵn sàng, bản gốc tắt, có Chrome và Node 24, dùng `./lambda2/p8/e2e/rehearse.ps1 -Run e2e3`. Chọn mã chưa tồn tại. Trình chạy kích hoạt thử lỗi M07 trong vùng riêng. Đã thử chế độ `-AuditOnly` của trình chạy. Phiên e2e2 được điều phối từng bước, chưa chạy lại cả phiên qua trình bao một lệnh.
