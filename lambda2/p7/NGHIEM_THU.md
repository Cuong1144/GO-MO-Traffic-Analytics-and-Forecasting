# P7 · Biên bản diễn tập chuyển quyền trên GO-MO-P0

Ngày 19/12/2026, giờ Việt Nam. **Đạt diễn tập chức năng, đang chờ nghiệm thu thời gian thực. V1 giữ quyền phục vụ.** [Kế hoạch chuyển đổi 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md) và [cách xem tiến độ, dừng riêng P7](README.md).

## Phiên p7x trên bản sao

[Kết quả toàn phiên](../../tests/runtime/lambda2_a18/p7x/09-rehearsal.json) và [kiểm tra lại độc lập](../../tests/runtime/lambda2_a18/p7x/recheck.json) xác nhận đủ bảy lần chuyển theo thứ tự và bảy lần quay lui trên bản sao sổ. [Tám phiên HTTP](../../tests/runtime/lambda2_a18/p7x/http.jsonl) ghi 1.070 lượt thành công, không có lỗi. Chỉ nhóm đọc thử nghiệm thay đổi nguồn.

| Bước | Bằng chứng và kết quả |
|---|---|
| W1 | [60 phút sự kiện](../../tests/runtime/lambda2_a18/p7x/02-w1.json) với 266.340 khóa, 173 lượt HTTP, phát lại trong 62,57 giây. [Đồng bộ đến phút 180](../../tests/runtime/lambda2_a18/p7x/02-aligned.json) sau khi kiểm tra lại checksum trên ba kho. |
| G06 và G07 | [Bốn lượt dự báo mới](../../tests/runtime/lambda2_a18/p7x/03-forecast.json), 213.072 điểm. [Danh mục G07](../../tests/runtime/lambda2_a18/p7x/04-archive.json) giữ bản dự phòng cho cả 5 ID. Bốn ID cũ tiếp tục đọc từ V1. ID mới nhất có 53.268 điểm trên Hive, thử đăng ký lại giữ nguyên marker. |
| Batch và M08 | [Đối chiếu qua M11](../../tests/runtime/lambda2_a18/p7x/comparison.json) trên 3 giờ nguồn đã lưu, 53.268 vị trí cảm biến theo khung giờ, sai lệch từng giờ bằng 0. Kiểm tra bản ghi SQLite và MySQL, sau đó đọc lại qua HTTP cả trước, sau chuyển và khi quay lui. [Ngày Madrid phát lại](../../tests/runtime/lambda2_a18/p7x/05-batch.json) dùng 3 giờ lặp 8 lần, giữ báo cáo trước khi thiếu giờ và bù đúng giờ đến muộn. |
| M03, G01 | [5.258 cảm biến](../../tests/runtime/lambda2_a18/p7x/06-snapshot.json) và [803.459 bản ghi Raw](../../tests/runtime/lambda2_a18/p7x/07-raw.json) trên ba partition khớp nội dung và offset. |
| M07 | [Bốn lần kích hoạt systemd riêng](../../tests/runtime/lambda2_a18/p7x/08-jobs.json) theo lịch rút ngắn. Bỏ một nhịp, mô phỏng mất xác nhận, chạy bù và mở lại bộ quét. Số lần xử lý ba giờ lần lượt là 1, 2, 1. Ba marker giữ nguyên thời điểm sửa sau khi phát lại. |
| Quay lui và hồi quy | [Sổ quay lui](../../tests/runtime/lambda2_a18/p7x/return.json) giữ đủ 5 ID và nguồn đối soát. Thử khóa riêng Batch khi V1 không thể biểu diễn bản sửa. [57 bài V1](../../tests/runtime/lambda2_a18/p7x/regression.log) và [40 bài Windows](../../tests/runtime/lambda2_a18/p7x/checks.log) đạt. [19 dịch vụ V1 và các tiến trình dùng chung](../../tests/runtime/lambda2_a18/p7x/isolation.json) khớp mốc đầu. |

Khi đĩa bận, [mẫu W1 của p7d](../../tests/runtime/lambda2_a18/p7d/w1.jsonl) tại chỉ số 82 mất 23,55 giây xử lý. Độ trễ công bố lớn nhất tính từ mốc dự kiến là 26,49 giây, dưới giới hạn kiểm tra nhịp 40 giây. Đây là số đo riêng của P7. Đã tạm dừng riêng đồng bộ `p7x` tại phút 147 và bổ sung [điều kiện chờ tải đĩa](budget.py) trước khi tiếp tục.

[Mốc kiểm tra lúc 14 giờ 56 ngày 19/12](../../tests/runtime/lambda2_a18/p7x/checkpoint.json) ghi nhận T06 có 35/1.440 mẫu, không sai khác, 45 vị trí không tồn đọng. W1 của `p7d` có 34/60 mẫu và 601 lượt HTTP không lỗi. Chưa nghiệm thu thời lượng của hai phiên này. Có 248 tệp gốc khớp mã băm, kích thước và thời điểm sửa VHDX gốc giữ nguyên.

## Kiểm tra bổ sung ngày 19/12/2026

Các kết quả sau thuộc hai vùng thử riêng. Phiên đo theo đồng hồ thực `p7d` và T06 `p6e` tiếp tục chạy. Chưa lấy thời gian đo từ các lượt diễn tập.

| Hạng mục | Kết quả và bằng chứng |
|---|---|
| Ngày lịch sử | [Tệp nguồn và SHA-256](../../tests/runtime/lambda2_a18/p7day/source.json) trích ngày 09/01/2022 theo Europe/Madrid từ `data/traffic_data_2022.csv`. [Kiểm tra khóa](../../tests/runtime/lambda2_a18/p7day/01-grid.json) cho thấy 4.418 cảm biến × 96 mốc = 424.128 dòng. Không thiếu metadata. Có 27 ID ngoài mô hình và 48 ID mô hình vắng mặt trong ngày, nên không thay trục G05. |
| Hive và M08 | [6 bảng khớp](../../tests/runtime/lambda2_a18/p7day/02-day.json) với quy tắc kiểm tra độc lập M08. Có 424.128 dòng biến động, 424.128 dòng mức giao thông, 164 bất thường, 4.418 nhóm cảm biến, 1 đợt ùn tắc, 75 dòng độ phủ. Đã cộng lại 24 giờ cho từng chỉ tiêu và so [tham chiếu](../../tests/runtime/lambda2_a18/p7day/reference.json) với [Hive](../../tests/runtime/lambda2_a18/p7day/hive.json). Không chạy Pig lần mới trên ngày lịch sử này. |
| G07 | [Bộ ghép G07](../../tests/runtime/lambda2_a18/p7proof/01-archive.json) nhận lại 27 phần đảo thứ tự và một phần gửi trùng. ORC khớp từng byte với tệp HDFS của `p7a`. Từ chối thiếu phần cuối và trường hợp lấy phần trùng thay phần bị thiếu. |
| M07 | [Mở lại bộ quét](../../tests/runtime/lambda2_a18/p7proof/02-scanner.json) sau khi bỏ một nhịp và thử mất xác nhận. Đọc lại manifest, checksum và thời điểm sửa của cả 3 marker. |
| Quyền công bố | [Phát lại sổ quyết định](../../tests/runtime/lambda2_a18/p7proof/04-recheck.json) trong SQLite tạm, xác minh 7 lần chuyển và 7 lần quay lui, 6 điểm lưu trạng thái. Các kiểm tra mới chặn ID ngoài danh mục, offset hở hoặc trùng, sai snapshot và marker thiếu. |
| Hồi quy | [57 kiểm thử trên V1 bản sao](../../tests/runtime/lambda2_a18/p7proof/regression.log) và [34 kiểm thử trên Windows](../../tests/runtime/lambda2_a18/p7proof/checks.log) đều đạt, gồm cả các ca từ chối sai thời lượng, mất nhịp và ngày đổi giờ 23/25 giờ. |

**Điều kiện còn mở.** Sau W1, bộ điều phối sẽ kiểm tra các mốc công bố trước khi sang G06. G06 cần đủ 4 lần cách nhau 15 phút và truy vấn lại ID cũ. G07 phải đăng ký Hive và thử lại. Batch phải quan sát đủ 86.400 giây, qua ngày, bù giờ trễ và kiểm tra riêng từng giờ lịch sử. Sau đó mới xét M03, G01, M07 và quay lui. Dữ liệu kiểm chứng bổ sung có tên luồng riêng `history_p7day`. Không nhập các bản ghi này vào luồng mô phỏng. Chưa cấp quyền chuyển toàn luồng hoặc vận hành thật.

## Kết quả trên dữ liệu phát lại

Phiên `p7a` dùng luồng `sim_e2e_20261215`. Sổ có 7 lần chuyển trong 5 nhóm của kế hoạch. API dành cho nhóm thử đọc W1 và dự báo từ SQLite hoặc MySQL theo cùng một thế hệ. Các mẫu sự kiện sau 3 giờ đã lưu được gắn mốc thời gian mới để kiểm thử ranh giới. Không tác động offset của các nhóm đang phục vụ.

| Nhóm | Kiểm chứng và kết quả |
|---|---|
| 1 · M11 | [Chuẩn bị 60 phút](../../tests/runtime/lambda2_a18/p7a/01-prepare.json), [thêm 60 phút sự kiện](../../tests/runtime/lambda2_a18/p7a/02-w1.json) với 266.340 khóa và 166 yêu cầu HTTP. Đo thực tế 55,83 giây cho đoạn thứ hai. Khớp đến phút 180 sau khi xác minh lại các mốc đã ghi. |
| 2 · G06 | [4 kỳ liên tiếp](../../tests/runtime/lambda2_a18/p7a/03-forecast.json), 213.072 điểm. So dự báo từ ma trận đầu vào với đầu ra ghép từ M16. Đọc lại ID cũ. Bốn khung bổ sung được dịch thời gian từ giờ đầu. |
| 3 · G07 | [Đăng ký và thử lại Hive](../../tests/runtime/lambda2_a18/p7a/04-archive.json) với ID cuối đã ghi trong sổ. 53.268 điểm, 4.439 cảm biến, 12 mốc từ 15 đến 180 phút. Marker giữ nguyên thời điểm sửa. |
| 4 · Batch và M08 | [Ngày Madrid](../../tests/runtime/lambda2_a18/p7a/day.json) gồm ba giờ nguồn lặp tám lần. Thử giữ phiên cũ khi thiếu một giờ và bù giờ đó. [Kết quả](../../tests/runtime/lambda2_a18/p7a/05-batch.json) chỉ xác nhận logic đối soát và tổng hợp theo ngày mẫu. |
| 5 · M03, G01, M07 | [Snapshot 5.258 cảm biến](../../tests/runtime/lambda2_a18/p7a/06-snapshot.json), [803.459 bản ghi Raw ở 3 partition](../../tests/runtime/lambda2_a18/p7a/07-raw.json), [3 marker HDFS](../../tests/runtime/lambda2_a18/p7a/08-jobs.json) với số lần xử lý 1, 2, 1. Bộ quét thử bỏ nhịp thứ hai và phát lại sau mất xác nhận. |

[Quay lui trên bản sao sổ](../../tests/runtime/lambda2_a18/p7a/return.json) theo thứ tự M07 → G01 → M03 → Batch/M08 → G07 → G06 → W1. Sau đối chiếu cả hai kho, cả 5 ID dự báo vẫn đọc được. Trường hợp V1 không thể biểu diễn sửa đổi được thử bằng cách khóa công bố Batch/M08 và giữ số liệu đã xác minh. [Kết quả tổng hợp](../../tests/runtime/lambda2_a18/p7a/09-rehearsal.json) giữ cả lỗi quan sát, không cấp quyền chuyển thật.

## Gián đoạn và xử lý

[Đọc lại sau phục hồi](../../tests/runtime/lambda2_a18/p7a/10-recovery.json) đã đạt. Cả 45 vị trí V1 và V2 khớp trước và sau khi mở lại, không có tồn đọng. Đã kiểm tra sổ chuyển quyền, 180 phút W1, 5 ID dự báo, 803.459 bản ghi Raw và 3 marker. [P7d đã nạp đủ 60 phút nền](../../tests/runtime/lambda2_a18/p7d/01-prepare.json). [Theo dõi W1](../../tests/runtime/lambda2_a18/p7d/progress.json) bắt đầu lúc 14 giờ 23 ngày 19/12. Sớm nhất lúc 15 giờ 23 mới có thể xét đủ thời lượng cho bước này.

- `p7a` dừng khi M17 báo dữ liệu cũ trong bước đồng bộ sau W1. Sau khi đối chiếu lịch sử trên ba kho, bước này tiếp tục từ phút 141 đã ghi. Khi kiểm tra G06, sửa phép đánh số kỳ và so thời điểm công bố với đúng kho đang phục vụ vì hai kho commit độc lập. Đối chiếu lại cả bản ghi đã commit trước khi đi tiếp.
- `p7b` dừng ở 2 phút khi Windows vào Modern Standby do đóng nắp. `p7c` có [28 mẫu phút](../../tests/runtime/lambda2_a18/p7c/progress.json) trước khi mất quan sát. T06 `p6c` có 97/1.440 mẫu, từng bị gián đoạn khoảng 58 phút. Khi kiểm tra lại, cả hai distro WSL đều đã tắt. Không đủ bằng chứng để quy lần WSL dừng cuối cho thao tác đóng nắp.
- Đã mở lại riêng GO-MO-P0. [Mốc trước khi dừng](../../tests/runtime/lambda2_a18/p6c/before.json) và [mốc phục hồi](../../tests/runtime/lambda2_a18/p6e/before.json) khớp checksum phút, ID và số liệu dự báo mạng, 21 vị trí V1. Xác lập lại PID sau khởi động. [Kiểm tra cô lập P7](../../tests/runtime/lambda2_a18/p7d/00-preflight.json), [57 bài V1](../../tests/runtime/lambda2_a18/p7d/regression.log) và [25 bài trên Windows](../../tests/runtime/lambda2_a18/p7d/regression-windows.log).
- [T06 p6e](../../tests/runtime/lambda2_a18/p6e/progress.json) và [P7 p7d](../../tests/runtime/lambda2_a18/p7d/) là hai lần đo mới. Bắt đầu lại từ đầu. Không cộng dồn thời gian giữa các phiên. Phép thử T06 dùng journal Raw và SQLite. Cần chờ kiểm toán 24 giờ riêng. P7 đo W1 60 phút, bốn kỳ G06, G07, Batch 24 giờ và kiểm tra lại M03/G01/M07 theo thứ tự. Điều kiện về dữ liệu thật và chuyển toàn luồng vẫn mở.
