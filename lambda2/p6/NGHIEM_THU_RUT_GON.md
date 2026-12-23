# Biên bản nghiệm thu rút gọn trên GO-MO-P0

Ngày 20/12/2026, giờ Việt Nam. **Đạt 8/8 nhóm kiểm tra trên laptop** theo [kế hoạch chuyển đổi 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md). [Kết quả tổng hợp](../../tests/runtime/lambda2_a18/short-acceptance/watch-1797737194081017300/final.json) giữ quyền công bố ở V1, chưa cấp quyền chuyển thật, thu hồi hoặc xóa dữ liệu.

| Nhóm | Kết quả đọc lại |
|---|---|
| P6 ngoài T06 | Đạt lại T01–T05, T07 và T08 từ bằng chứng lưu. [Hồ sơ](../../tests/runtime/lambda2_a18/p6d/non-t06.json) |
| HTTP V2 | Bộ đọc thử đạt hai mức đồng thời, năm lần công bố, phục hồi và quay lui. Cổng 18767 giữ nguyên. P95 qua cổng định tuyến khi diễn tập là 86,05 ms, cần đánh giá riêng trước khi chuyển thật. [Biên bản HTTP](../p2/HTTP_V2.md) |
| T06-A | [p6sa2](../../tests/runtime/lambda2_a18/p6sa2/result.json) phát đủ 1.440 phút trong 2.482,87 giây theo đồng hồ, tương đương 34,8×. Đủ 6.427.672 bản ghi Raw, 6.392.160 khóa, 96 W2, 85 dự báo. Qua ngày Madrid lúc phút thứ 841. G06 P95 đạt 1,88 giây. |
| T06-B | [p6sb2](../../tests/runtime/lambda2_a18/p6sb2/result.json) nạp 165 phút rồi đo riêng 3.600,96 giây. W1 đủ 60 mẫu với P95 xử lý 0,101 giây. P95 tính từ biên là 3,756 giây. Bốn lần G06 mất 2,17, 2,77, 1,93 và 1,99 giây. |
| T06-C | [p6sc1](../../tests/runtime/lambda2_a18/p6sc1/result.json) ngắt tiến trình con trước commit, sau commit và trước xác nhận. Ba lần mở lại mất 0,77–0,91 giây. Đối chiếu 65 phút với 288.535 khóa, đủ cửa sổ, tổng ngày, vị trí và dự báo cũ. Yêu cầu phát lại sau mất xác nhận không làm tăng tổng. |
| P7 W1 | [p7s2](../../tests/runtime/lambda2_a18/p7s2/02-w1.json) quan sát 3.600,09 giây qua biên giờ. Khớp 266.340 khóa. [1.052 lượt HTTP](../../tests/runtime/lambda2_a18/p7s2/http.jsonl) không lỗi, P95 25,54 ms. Mẫu công bố trễ nhất 13,64 giây, dưới ngưỡng 40 giây. |
| P7 phát lại | [p7x](../../tests/runtime/lambda2_a18/p7x/09-rehearsal.json) kiểm toán lại bảy bước đi và bảy bước quay lui, bốn G06, năm ID, Hive, bốn biên nhận lịch, Batch/M08 qua ngày có bù giờ trễ. Ba giờ nguồn lặp tám lần, có thêm đối chứng độc lập 424.128 hàng từ [p7day](../../tests/runtime/lambda2_a18/p7day/02-day.json). |
| Quan sát P8 | 218 mẫu M17 trong 3.598,50 giây giữa mẫu đầu và cuối của cửa sổ B, vượt yêu cầu 30 phút. Khoảng cách lớn nhất 23,58 giây, đủ 45 vị trí, độ trễ tiêu thụ bằng 0. |

## Đối chiếu bổ sung

[Kiểm tra trực tiếp lưới dự báo](../../tests/runtime/lambda2_a18/p6sg2/grid.json) xác nhận 4.527.780 điểm trên 85 phiên của A. Cả 213.072 điểm tại bốn mốc chung của B đều khớp về cảm biến, thời điểm, chân trời 15–180 phút, lưu lượng và độ chiếm dụng. Đối chiếu theo thời điểm và giá trị vì mỗi lượt có thời điểm chốt đầu vào riêng, mã dự báo có thể khác.

A có 48 lần nhường đĩa. P95 tính từ lịch phát 45× là 382,60 giây. Đây là mức trễ so với lịch phát nhanh. Phép đo độ trễ theo tốc độ thực nằm ở B. [75 bài kiểm thử hồi quy](../../tests/runtime/lambda2_a18/shortboot1/regression.log) đều đạt.

## Giới hạn và cách tái lập

- p6f đã dừng theo yêu cầu ở 67 mẫu, giữ [HOLD](../../tests/runtime/lambda2_a18/p6f/07-audit.json). p6sa1 dừng khi đĩa bận. Khi kiểm tra lại, WSL đã tắt, p6sb1 và p7s1 chỉ còn 50 và 56 mẫu đo. Chưa xác định nguyên nhân lần tắt đó. Không cộng dồn thời lượng. Không khởi động lại lượt 24 giờ.
- Sau [phục hồi bản sao](../../tests/runtime/lambda2_a18/shortboot1/recovered.json), kiểm tra 45 vị trí, checksum phút cuối, dự báo và cấu hình đọc. [Kiểm tra cuối](../../tests/runtime/lambda2_a18/shortboot1/final-services.json) cho thấy 19 dịch vụ nền giữ PID, API và M17 của V2 không khởi động lại, cổng thử đã đóng. Bản gốc GO-MO vẫn tắt, 248 tệp và thông tin ổ đĩa gốc khớp mốc ban đầu.
- Chưa chứng minh độ bền liên tục 24 giờ hoặc một tuần sau chuyển thật. P7 kết hợp hai phần chứng cứ độc lập. Không thay người đọc trên cổng đối chứng. Thời hạn giữ dữ liệu được giữ nguyên.
- Tại thư mục dự án, chạy `python -B -m lambda2.p8.laptop --save` để tính lại tám nhóm. Để kiểm tra lưới bằng một mã mới, trong Bash root của GO-MO-P0 chạy `P6_RUN=p6sg3 bash lambda2/p6/run.sh short_grid p6sa2 p6sb2 final`. Xem [quy trình tách từng bài](DE_XUAT_T06_LAPTOP.md).
