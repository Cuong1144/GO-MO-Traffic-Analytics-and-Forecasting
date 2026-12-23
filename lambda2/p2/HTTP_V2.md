# Kiểm thử HTTP V2 trên GO-MO-P0 ngày 19/12/2026

## Kết luận

Bộ đọc thử trên `127.0.0.1:28771` đạt cả hai lượt khi dữ liệu đã nạp. V1 ở 8767 tiếp tục phục vụ. API V2 ở 18767 vẫn chạy mã cũ. Không dùng kết quả này thay cho `p6/05-profile.json` hoặc biên bản P6 của phiên p6f.

| Truy vấn | Mẫu mỗi lượt trên cổng thử | P95 cổng 28771 (ms) | Ngưỡng P99 V1 (ms) | P95 cổng 18767 (ms) |
|---|---:|---:|---:|---:|
| Lặp, 1 yêu cầu | 60 | 6,73 / 6,58 | 9,11 / 10,10 | 22,22 / 22,31 |
| Lặp, 2 đồng thời | 120 | 12,75 / 11,73 | 32,88 / 22,14 | Không đo |
| Đổi cảm biến, 1 yêu cầu | 32 | 6,47 / 8,27 | 11,81 / 10,70 | 22,20 / 24,20 |
| Đổi cảm biến, 2 đồng thời | 64 | 10,96 / 13,87 | 13,80 / 20,88 | Không đo |

Cặp số theo thứ tự lượt 1 / lượt 2. Mỗi lượt dùng 32 cảm biến riêng. Hai yêu cầu đồng thời trong cùng cặp truy vấn cùng một cảm biến. Các cổng được đổi thứ tự, nghỉ 160 ms giữa các vòng. Chỉ đo một yêu cầu trên 18767 để giữ chỗ cho T06 trong giới hạn bốn kết nối tài khoản đọc. Chưa đo tải bão hòa hoặc nhiều thế hệ công bố liên tiếp với bộ đọc này.

## Cách đọc

[fast.py](fast.py) dùng lại giới hạn bộ nhớ và truy vấn của P6. Khi các nhánh đều dùng MySQL, API kiểm tra thế hệ đã công bố cho từng yêu cầu trên một kết nối dùng lại. Dữ liệu SQL chỉ được tái sử dụng trong cùng thế hệ. Nếu thiếu một phần, bộ đọc mở giao dịch chỉ đọc nhất quán và kiểm tra lại thế hệ. Khi kết nối lỗi, bộ đọc xóa bộ đệm và trả lỗi. M11 tính lại tuổi dự báo và các mốc tương lai. M13 và M17 vẫn được đọc ở mỗi lần trả lời.

Phiên thử nạp trước một luồng ở thế hệ 2 trong 6,13 giây tính cả khởi động. Đỉnh bộ nhớ của tiến trình đọc là 60.316 KiB. Trong 619 lần đọc kể cả đối chiếu và kiểm tra độ mới, 591 lần dùng đủ dữ liệu đã lưu. Trước khi đo, bộ thử đối chiếu 64 phản hồi trạng thái trên 17 luồng, 9 mã dự báo và các trường hợp biên, cùng 5 yêu cầu trang và mã lỗi. M17 được kiểm tra riêng về độ mới, cảnh báo và số phân vùng. PID của 25 dịch vụ và cấu hình chọn nguồn giữ nguyên.

## Kiểm tra lại

Từ PowerShell tại thư mục dự án, tính lại từ mẫu gốc mà không mở WSL. Bộ kiểm tra đối chiếu cả mã nguồn dùng khi đo. Bằng chứng nằm ở `tests/runtime/lambda2_a18/p6http`.

```powershell
python -B -m lambda2.p2.http_review 1797698443689728201
python -B -m unittest lambda2.p2.test_http_review
```

Lệnh đo dưới đây chỉ dành cho giai đoạn W1 của p7e khi p6f đang hoạt động trên bản sao. Chạy tại thư mục dự án bằng Bash root trong GO-MO-P0. Bộ thử tự đóng 28771 sau khi đo. Để yêu cầu dừng sớm, tạo tệp `stop` riêng trong `p6http`. Không dùng tệp dừng của p6f hoặc p7e.

```bash
set -eu
test "$WSL_DISTRO_NAME" = GO-MO-P0
mkdir -p tests/runtime/lambda2_a18/p6http
bash lambda2/p2/run.sh test_fast
systemd-run --quiet --wait --pipe --collect --unit=gomo-v2-p6http-check \
  --working-directory=/mnt/d/ML/BTLBigdata --setenv=WSL_DISTRO_NAME=GO-MO-P0 \
  --setenv=P6_RUN=p6http --setenv=P3_RUN=p3 --setenv=P4_RUN=p4 \
  --property=CPUQuota=60% --property=IOWeight=10 --property=MemoryMax=760M \
  --property=RuntimeMaxSec=650 /bin/bash lambda2/p2/run.sh fast_check
```

Khi các phiên phụ thuộc kết thúc, cần đo lại đúng cổng V2 bằng quy trình P6 với cả hai mức đồng thời, lưu biên bản mới và giữ nguyên bằng chứng cũ. Kết quả của bản sao không mở quyền chuyển thật.

## Thử đổi thế hệ, mất kết nối và quay lui trên dữ liệu phát lại

[Bài thử nâng cao](http_drill.py) dùng bộ đọc PublishedReader trong quy trình P6 với MySQL riêng không mở TCP, hai kho SQLite riêng và cổng localhost 28871–28873. Dịch vụ systemd đặt giới hạn CPU 75%, RAM 1.850 MiB, không dùng swap. Thư mục tạm nằm trên tmpfs riêng, socket MySQL chung bị ẩn. Bằng chứng ghi vào thư mục mới. Từng lần chạy dùng một mã riêng. Không dùng cùng lúc với bài P6 khác cần các cổng này.

Điều kiện chạy lại là GO-MO-P0 đang hoạt động, p6f còn gửi mẫu tốt, p7e đã có biên bản gián đoạn và còn đủ dung lượng. Chạy từ gốc dự án trong Bash root của bản sao với mã chưa sử dụng dạng `p6dh` kèm 1–5 chữ thường hoặc chữ số. Ví dụ cho một lượt mới là `bash lambda2/p2/http_drill.sh p6dhnew`. Nếu cần dừng sớm, tạo tệp `stop` trong đúng thư mục của bài HTTP. Kiểm tra `driver.log` và kết quả sau khi dịch vụ thu hồi bộ nhớ tạm.

- Lần lượt công bố mốc phút 176 đến 180. So từng bảng với SQLite, đọc qua HTTP trước và sau khi nạp lại bộ đệm. Nạp lại chủ động là thao tác của bộ thử. Chưa đo tự động nạp lại trên cổng 18767.
- Với yêu cầu đang xử lý, kiểm tra phản hồi vẫn thuộc tuyến cũ. Từ chối quay lui khi V1 thiếu phút hoặc ID dự báo. Chỉ quay lại V1 khi hai bên khớp. Khởi động lại bộ đọc và kiểm tra lại cả hai ID.
- Ngắt duy nhất kết nối đọc của MySQL tạm sau khi bộ đệm đã nóng. Yêu cầu đầu trả 503 và xóa bộ đệm. Yêu cầu sau phải tự kết nối và khớp lịch sử. Lỗi 503 được chủ động tạo trong bài riêng, tách khỏi chuỗi đo liên tục.
- Tính lại P95 của bộ đọc thử và P99 của V1 trên 60 mẫu đơn và 120 mẫu đồng thời. Báo riêng độ trễ lần đầu ngay sau mỗi thay đổi. Không suy rộng ngưỡng khi đã nạp sang mọi yêu cầu lạnh.

Trên Windows, `python -B -m lambda2.p2.http_accept p6dh2` kiểm tra lại mẫu gốc, nhật ký quay lui, sự cố kết nối, mã nguồn, PID và dấu vân tay các tệp p7e. Kết quả chỉ dành cho bộ đọc thử.

### Kết quả ngày 20/12/2026

Lượt p6dh1 tự dừng do tải đĩa, không nghiệm thu. Sau khi đệm nhật ký HTTP vào vùng nhớ tạm, [p6dh2](../../tests/runtime/lambda2_a18/p6http/p6dh2-1797701193372055200-accept.json) đã hoàn thành cả năm lần công bố, 799.020 khóa phút và 468 yêu cầu liên tục không lỗi khi đổi tuyến. Quay lui mất 3,12 giây. Sau khi cố ý ngắt kết nối ở bài riêng, API trả 503, xóa bộ đệm, kết nối lại và đọc được hai ID. Khởi động lại bộ đọc thành công. Giữ nguyên 24 PID còn hoạt động, cấu hình chọn nguồn và các tệp p7e. MySQL thử đã đóng.

P95 khi dữ liệu đã nạp đạt 6,57 và 11,18 ms, dưới P99 V1 tương ứng 7,35 và 18,32 ms. Bốn lần đầu đọc dữ liệu mới mất 17,81–23,14 ms. P95 qua cổng định tuyến trong suốt lần chuyển đạt 86,05 ms. Số này bao gồm giai đoạn công bố và nạp lại dưới giới hạn tài nguyên. Cần đo riêng và giảm độ trễ đường này trước khi kết luận hiệu năng đầu cuối. Cổng 18767 chưa đổi bộ đọc.
