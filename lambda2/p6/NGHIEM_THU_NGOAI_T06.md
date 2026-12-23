# P6 · Nghiệm thu trên GO-MO-P0 ngày 19/12/2026

**Đạt 7/7 hạng mục ngoài T06 trong môi trường thử. P6 tổng thể vẫn HOLD.** V1 giữ quyền phục vụ. Không chuyển P7. [Kế hoạch 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md) · [Kết quả máy đọc được](../../tests/runtime/lambda2_a18/p6d/non-t06.json) · [Biên bản trước](NGHIEM_THU.md)

| Mục | Kết luận | Bằng chứng |
|---|---|---|
| T01 | Đạt theo lần phát nhanh đã lưu. 180 phút, 799.020 khóa, 12 W2 và 53.268 điểm. Hai lần diễn tập mới cùng khớp mốc cuối. | [Phát nhanh](../../tests/runtime/lambda2_a18/p6/fast.json) · [Ba giờ đối chiếu](../../tests/runtime/lambda2_a18/p5/03-reconcile.json) |
| T02 | Đạt. Thử lại Kafka với 12 bản lặp và 1 xung đột. Dùng lại bằng chứng 4.439 bản lặp, mất vùng, thiếu cửa sổ. Kịch bản đổi giờ Madrid được chạy lại. | [G02](../../tests/runtime/lambda2_a18/p3_p6d/01-transport.json) · [Dữ liệu thiếu](../../tests/runtime/lambda2_a18/p6/03-faults.json) · [Đổi giờ](../../tests/runtime/lambda2_a18/p4_p6d/02-clock.json) |
| T03 | Đạt. Bốn worker nhận lại việc trong 60 giây. Có số đo riêng cho khởi động và xử lý phần còn lại. | [Nhật ký](../../tests/runtime/lambda2_a18/p6d/worker.log) · [Đọc lại](../../tests/runtime/lambda2_a18/p4_p6d/04-readback.json) |
| T04 | Đạt. G06 công bố khi Hive đang chờ. Kiểm tra lại MySQL trước và sau commit. Kế thừa phép thử hàng đợi, M09 và M10. | [Hai đích](../../tests/runtime/lambda2_a18/p4_p6d/04-sinks.json) · [M09](../../tests/runtime/lambda2_a18/p5/05-recovery.json) · [M10](../../tests/runtime/lambda2_a18/p5/06-jobs.json) |
| T05 | Đạt. Giữ bộ kiểm tra 17 luồng, 9 phiên. Chạy lại HTML, API, tham số sai, mã cũ và mới, truy vấn đang xử lý khi đổi tuyến trên dữ liệu phát sinh. | [Bộ API cũ](../../tests/runtime/lambda2_a18/p6/01-api.json) · [HTTP mới](../../tests/runtime/lambda2_a18/p6di/rehearsal-http.jsonl) |
| T07 | Đạt với bộ đọc thử có chỉ mục, trên một luồng và hai mức tải. Có đo riêng độ trễ ngay sau công bố và khi dữ liệu đã nạp. | [Ba chế độ và tài nguyên](T07.md) · [Kết quả mới](../../tests/runtime/lambda2_a18/p6di/latency.json) |
| T08 | Đạt trong diễn tập. Chặn mốc thiếu, bù đủ dữ liệu, khởi động lại và đọc lịch sử. Đã thử đổi ngày, consumer gần hết hạn và kế thừa kiểm thử lịch lỡ P5. | [Đổi tuyến](../../tests/runtime/lambda2_a18/p6di/rehearsal-routing.jsonl) · [Khởi động lại](../../tests/runtime/lambda2_a18/p6di/restart.json) · [Lịch lỡ](../../tests/runtime/lambda2_a18/p5/06-scan.json) |

## Đo phục hồi T03

Đồng hồ đơn điệu bắt đầu ngay trước khi tạo tiến trình thay thế. G02, G06 và G07 tính đến lần nhận bản tin hợp lệ đầu tiên rồi đo tới khi hoàn tất xử lý và commit. G05 tính đến khi bắt đầu nhận cửa sổ thứ 12 rồi đo tới khi xếp dự báo vào hàng đợi. Đăng ký Hive tính đến khi bắt đầu ghép lại dữ liệu rồi đo tới khi kiểm tra marker thành công. Thời gian từ lúc sự cố xảy ra đến khi người vận hành ra lệnh khởi động lại nằm ngoài phép đo.

| Tiến trình | Nhận việc (giây) | Xử lý phần còn lại (giây) | Tổng (giây) |
|---|---:|---:|---:|
| [G02](../../tests/runtime/lambda2_a18/p6d/G02.json) | 9,78 | 1,17 | 10,95 |
| [G05](../../tests/runtime/lambda2_a18/p6d/G05.json) | 3,34 | 1,42 | 4,76 |
| [G06](../../tests/runtime/lambda2_a18/p6d/G06.json) | 9,57 | 0,40 | 9,97 |
| [G07](../../tests/runtime/lambda2_a18/p6d/G07.json) | 9,60 | 0,39 | 9,99 |
| [Đăng ký Hive của G07](../../tests/runtime/lambda2_a18/p6d/Hive.json) | 2,35 | 56,48 | 58,84 |

Chỉ ngắt tiến trình con của phép thử. G02 dừng sau giao dịch cục bộ và trước commit Kafka. G05 dừng ở 11/12 cửa sổ. G06 và G07 dừng ở 26/27 phần. G07 còn thử lỗi ở điểm kết nối riêng sau khi ghi ORC và trước Hive. Đã kiểm tra lại 53.268 điểm MySQL và ORC, truy vấn Hive xác nhận 4.439 cảm biến và các mốc 15–180 phút.

## Diễn tập bộ đọc mới

[trial_store.py](trial_store.py) dùng hai cơ sở dữ liệu thử riêng `gomo_trial_p6d` và `gomo_trial_p6di`, mỗi kho có tài khoản riêng. Phép thử mô phỏng công bố tăng dần với các bản ghi mới và tổng ngày theo từng phiên. Không thử sửa dữ liệu hồi tố. [advance.py](advance.py) dùng lại Snapshot và Pilot của T07. Cổng 28871 chuyển giữa 28872 (M11 SQLite) và 28873 (MySQL tối ưu). Chỉ nhận kết nối loopback. Không thay tuyến 8767, 18767 hay 28770.

Lượt đầu dừng vì thời điểm M11 ghi `published_utc` khác nhau giữa hai lần nhập độc lập. Đã giữ [nhật ký lần dừng](../../tests/runtime/lambda2_a18/p6d/routing.jsonl). Phép kiểm đã sửa xác nhận thời điểm công bố với bản ghi của từng kho trước khi so sánh chéo. Thời gian sự kiện, mã phiên, nguồn, trạng thái thiếu và số đo vẫn phải khớp.

Hai lần chạy đầy đủ đều chuyển từ phút 176, thêm 4 phút và một phiên 53.268 điểm với đủ trục cảm biến. Từ chối chuyển khi thiếu snapshot, checkpoint hoặc chậm một partition. Khi quay lại, V1 bù đủ phút nhưng còn thiếu mã dự báo vẫn bị chặn. Sau khi bù đủ, kiểm tra cả hai mã dự báo, kiểm tra lại sau khởi động và từ chối con trỏ không có bằng chứng. Mã băm của 180 phút, tổng tích lũy, hai tập điểm cùng ba vị trí nguồn khớp giữa hai lượt.

| Chỉ số | [p6d](../../tests/runtime/lambda2_a18/p6d/switch.json) | [p6di có chỉ mục](../../tests/runtime/lambda2_a18/p6di/switch.json) |
|---|---:|---:|
| Yêu cầu nền thành công | 266/266 | 258/258 |
| Quay lại V1 kể cả bù dữ liệu | 2,45 giây | 2,35 giây |
| P95 qua cổng khi chuyển | 24,94 ms | 24,27 ms |
| P99 qua cổng khi chuyển | 587,32 ms | 31,44 ms |
| Chậm nhất trong 4 lần đọc đầu sau đổi phiên | 630,98 ms | 29,32 ms |

MySQL ước tính xét 387.469 hàng với khóa bắt đầu bằng phiên. Bổ sung chỉ mục theo luồng, cảm biến và thời gian, thêm chỉ mục tìm dự báo và phút. EXPLAIN trên kho mới ước tính 180 hàng cho truy vấn mẫu mới nhất và 60 hàng cho cửa sổ một giờ. Bốn lần đọc đầu ở p6di lần lượt mất 29,32, 18,08, 19,00 và 16,07 ms. Số lần đổi phiên còn nhỏ. [Mẫu qua cổng trước](../../tests/runtime/lambda2_a18/p6d/continuous.json) · [Mẫu qua cổng sau](../../tests/runtime/lambda2_a18/p6di/continuous.json)

Sau khi công bố, đo xen kẽ trực tiếp trên hai cổng với cùng dữ liệu. Ở mức một người đọc, P95 V2 5,06 ms so với P99 V1 5,20 ms (60 mẫu mỗi bên). Ở mức hai người, P95 V2 9,38 ms so với P99 V1 12,69 ms (120 mẫu mỗi bên). Biên ở mức một người còn hẹp. Ngưỡng này áp dụng cho tải ổn định đã nạp trước. [Mẫu HTTP gốc](../../tests/runtime/lambda2_a18/p6di/latency-samples.json) · [Thời gian nạp qua từng phiên](../../tests/runtime/lambda2_a18/p6di/refresh.jsonl)

## Đổi ngày, hết hạn và bảo toàn

- [Đổi ngày Madrid](../../tests/runtime/lambda2_a18/p6d/midnight.json) qua 23:59 và 00:00, đóng rồi mở lại SQLite, kiểm tra 8.878 khóa, ngày mới đặt lại tổng nhưng giữ cửa sổ 5 phút.
- [Hạn lưu Kafka](../../tests/runtime/lambda2_a18/p6d/retention.json) trên topic mới có hạn 60 giây, cảnh báo cả 3 partition sau 52–53 giây. Đọc đủ 6 bản tin, commit khi bản cũ nhất 54,54 giây, lag cuối 0. Thử mất dữ liệu bằng cách truyền cận dưới giả định vào hàm kiểm tra. Không xóa dữ liệu broker.
- [Kiểm tra cô lập](../../tests/runtime/lambda2_a18/p6d/isolation.json) ghi nhận 19 PID dịch vụ V1 giữ nguyên, ba tiến trình p6c không khởi động lại, 45 vị trí có lag 0 và ba cổng diễn tập đã đóng. 248 tệp nguồn khớp SHA-256. VHDX gốc được so kích thước và thời điểm sửa.
- [Nhật ký nguồn điện](../../tests/runtime/lambda2_a18/p6d/power.json) ghi nhận Modern Standby 10:35:46–10:52:09 giờ Việt Nam. [Giám sát p6c](../../tests/runtime/lambda2_a18/p6c/watch.jsonl) có khoảng trống 986,40 giây và hai lỗi M17. Không xác nhận được tính liên tục trong khoảng này. Giữ nguyên T06, không nối mẫu hay bỏ lỗi. Kiểm toán p6c vẫn xét hiệu năng của 18767. Kết quả thử trên 28873 chưa thay thế kết quả của 18767.

## Kiểm tra lại

Tại thư mục gốc dự án trên PowerShell, chạy `python -B -m lambda2.p6.accept` để tính lại từ bằng chứng đã lưu và đối chiếu nguồn. Lệnh không mở WSL. [Bộ nghiệm thu](accept.py) có 6 kiểm thử riêng, ngoài 57 kiểm thử V1, 8 kiểm thử Windows, 7 kiểm thử quyết định P6 và 11 kiểm thử bộ đọc. [Kết quả kiểm thử bổ sung](../../tests/runtime/lambda2_a18/p6d/accept-tests.log)

Muốn diễn tập lại riêng bộ đọc, dùng Bash root trong GO-MO-P0 khi cụm đang khỏe, các cổng 28871–28873 trống và p6c còn chạy. Chọn mã mới chưa dùng. Lệnh dưới đây tạo kho thử mới và giữ bằng chứng sau khi kết thúc.

```bash
test "$WSL_DISTRO_NAME" = GO-MO-P0 && systemd-run --wait --collect \
  --working-directory="$PWD" --setenv=WSL_DISTRO_NAME=GO-MO-P0 --setenv=P6_RUN=p6di2 \
  --property=CPUQuota=80% --property=IOWeight=15 --property=MemoryMax=1500M \
  --property=RuntimeMaxSec=900 /bin/bash lambda2/p6/indexed.sh
```

Xem cả `latency.json`, `switch.json` và `restart.json` của lượt mới. [complete_workers.sh](complete_workers.sh) dành cho chuỗi phục hồi p6d đã chạy. Script bỏ qua các bước có tệp kết quả, nên chạy lại trên thư mục cũ không tạo bằng chứng phục hồi mới.
