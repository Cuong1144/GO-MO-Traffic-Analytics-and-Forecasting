# Nghiệm thu rút gọn trên GO-MO-P0 từ ngày 20/12/2026

**Phạm vi áp dụng** là nghiệm thu kỹ thuật để trình diễn theo [kế hoạch 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md). Trình kiểm toán cũ vẫn giữ kết quả thời lượng thật. Không gắn PASS cho bất kỳ lượt nào bị gián đoạn.

## Vì sao không tiếp tục lặp bài 24 giờ trên laptop

Mỗi phiên phải phát đủ 180 phút đầu mới có dự báo G06. Trước khoảng trống HTTP đầu tiên lớn hơn 60 giây, p6c, p6e và p6f lần lượt có 36, 86 và 52 mẫu phút. Cả ba chưa có dự báo nào ở thời điểm đó. Độ trễ W1 P95 của phần đầu p6f khoảng 0,093 giây, thấp hơn mốc 5 giây. Lỗi đã xác minh trong phiên này là [Windows vào Modern Standby sau khi mở nắp](../../tests/runtime/lambda2_a18/lid-p6f-p7e/doi-chieu-20261220.md). Chưa có căn cứ kết luận CPU chậm gây gián đoạn.

## Ba bài có thể chạy riêng

| Bài | Cách làm | Điều kiện đạt trên bản sao |
|---|---|---|
| A. Một ngày dữ liệu | Phát lại 1.440 phút của [bộ thử hiện tại](traffic.py) ở tốc độ mục tiêu 30–45×. Nguồn 180 phút được dịch thời gian tám vòng, giữ đủ 4.439 cảm biến. | Đúng 6.427.672 bản ghi Raw, 6.392.160 khóa phút, 96 W2 và 85 ID G06 duy nhất. Đủ 53.268 điểm mỗi ID. Khớp V1/V2 từng cửa sổ, tổng ngày và vị trí, qua ngày Madrid, không thiếu hoặc cộng trùng. Ghi P95 trên 85 dự báo và chỉ rõ tải phát lại. |
| B. Một giờ theo đồng hồ thật | Nạp nhanh 165 phút đầu tương ứng 11 W2. Bắt đầu đồng hồ mới, chạy 60 phút tiếp theo ở 1× qua biên giờ. Nếu có thể dùng chung nguồn thử với P7 thì vẫn phải đo độc lập hai đường. | Có đủ 3.600 giây liên tục, 60 mẫu W1, bốn lần G06 cách nhau 15 phút. W1 P95 dưới 5 giây, từng lần G06 dưới 15 giây. Ghi cả bốn số đo vì bốn mẫu quá ít để suy rộng P95. Không lỗi M17, không có khoảng trống HTTP trên 60 giây hoặc giám sát trên 90 giây. Kiểm tra 45 vị trí, không tích lũy tồn đọng, về 0 khi chốt. |
| C. Phục hồi từ điểm lưu | Chỉ ngắt tiến trình thử riêng ở ranh giới đã biết và khi chưa commit. Khởi động lại từ điểm lưu, phát lại phần chưa xác nhận. | Đối chiếu với một lượt không ngắt trên cùng dữ liệu. So khóa, checksum, ID, vị trí từng partition, tổng ngày và lịch sử. Không mất sự kiện, không cộng lặp. Ghi thời gian khởi động và thời gian xử lý bù riêng. |

Bài A dùng lịch phát 45×, tối thiểu khoảng 32 phút. Thời gian thực tăng khi phải chờ đĩa, phát sinh 85 dự báo hoặc nạp dữ liệu. Chỉ SQLite của bài phát nhanh dùng synchronous=NORMAL, giữ nguyên thiết lập bền vững ở B, C và dịch vụ đang chạy. B dùng đồng hồ thời gian thực cho mốc phút, đồng hồ đơn điệu cho độ trễ xử lý, không ghép thời lượng trước và sau khi ngủ. Nếu B bị gián đoạn, chạy lại riêng B từ đầu, gồm cả bước nạp trước. Mỗi lần thăm dò kiểm tra cả hai API và M17, cách nhau tối đa 60 giây trong cửa sổ đo.

## Ảnh hưởng P7 và P8

- Giữ W1 đủ một giờ, bốn lần G06, G07/Hive, các bài M03, G01, M07 và kiểm tra quay lui. W1 p7e đã dừng ở 54/60, không lấy thêm sáu mẫu để chốt.
- Với Batch/M08 trên laptop, dùng kết quả phát lại theo giờ sự kiện. [p7x](../../tests/runtime/lambda2_a18/p7x/05-batch.json) kiểm tra đủ 24 giờ dữ liệu từ ba giờ nguồn lặp tám vòng, qua ngày và bù giờ đến muộn. Kiểm chứng độc lập trên 424.128 hàng của ngày 09/01/2022 từ p7day. [Biên bản](../../tests/runtime/lambda2_a18/p7x/09-rehearsal.json) ghi rõ chưa quan sát qua ngày theo đồng hồ thật. Nếu mã xử lý hoặc dữ liệu đầu vào thay đổi, chạy lại phần bị ảnh hưởng.
- Bài quan sát P8 trên bản sao dùng tối thiểu 30 phút trong cửa sổ B. Kiểm tra thêm đổi ngày ở A, phục hồi ở C, thử tải HTTP, lịch sử và đường quay lui. Không ghi nhận đây là quan sát sau chuyển thật.
- Không miễn kiểm tra HTTP, khả năng quay lui hay các điều kiện P8 độc lập. Cho phép chuẩn bị và thử nghiệm trên bản sao. V1 tiếp tục phục vụ. Kiểm tra liên tục 24 giờ của T06 và P7 vẫn dành cho môi trường luôn bật trước khi chuyển thật. Nếu chỉ cần báo cáo học phần, ghi giới hạn này trong kết luận.
- Các bài ngắn không chứng minh rò rỉ bộ nhớ sau nhiều giờ, độ ổn định suốt đêm, hành vi theo lịch thực hoặc tuổi dữ liệu ngoài thời gian đo. Không quy đổi 24 giờ dữ liệu thành 24 giờ vận hành.

## Vận hành và kiểm tra

Từ PowerShell ở gốc dự án, đọc lại bằng chứng bằng các lệnh sau. Trình tổng hợp không mở WSL. Khi thiếu kết quả hoặc có sai lệch, mã thoát là 1 và các phần liên quan giữ HOLD.

```powershell
python -B -m lambda2.p7.short_review
python -B -m lambda2.p8.laptop --day p6sa2 --hour p6sb2 --recovery p6sc1 --w1 p7s2 --save
python -B -m unittest lambda2.p8.test_laptop lambda2.p8.test_prepare lambda2.p7.test_continuity
```

Mỗi lượt phải có thư mục mới dưới `tests/runtime/lambda2_a18`. Khi cần chạy lại sau cùng một lần khởi động, chọn hậu tố số mới và chỉ chạy bài cần thay. Ví dụ trên Bash root tại gốc dự án trong GO-MO-P0, chạy riêng từng lệnh `bash lambda2/p6/short.sh p6sa3`, `bash lambda2/p6/short.sh p6sb3` hoặc `bash lambda2/p6/short.sh p6sc2`. Với W1, chạy từ PowerShell `python -B -m lambda2.p7.observe p7s3`. Bài dừng sau W1. Không chạy `--follow`. Truyền đúng các mã mới vào lệnh tổng hợp. Khi cần dừng, tạo tệp `stop` riêng trong thư mục bài đang chạy. Không dừng cả WSL.

Trước khi chạy, kiểm tra bản gốc đang tắt và bản sao có đủ dịch vụ. Tập PID sau phục hồi được ghim bằng `shortboot1/recovered.json`. Nếu máy khởi động lại, cần xác minh bộ dịch vụ, checksum, dự báo, cấu hình và 45 vị trí với bằng chứng trước đó rồi ghim lại PID cho phiên mới. Không thay mốc cũ trong khi còn bài đo. Các bài A, B, C và W1 phải cùng một mốc khởi động. Không khởi chạy A trong lúc nạp nền B hoặc P7. Giữ máy thức và cắm điện trong cửa sổ 60 phút.
