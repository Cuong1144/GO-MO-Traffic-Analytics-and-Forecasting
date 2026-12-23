# P7 · Chuyển từng chức năng trên bản sao

[Quy trình rút gọn hiện tại](../p6/DE_XUAT_T06_LAPTOP.md) đo W1 một giờ và kiểm toán độc lập sổ phát lại p7x. Dùng `python -B -m lambda2.p7.short_review` để kiểm tra phần phát lại hoặc `python -B -m lambda2.p8.laptop` để kiểm tra toàn bộ. Không chạy `--follow` cho các mã p7s kèm số. Các lượt p7d và p7e dưới đây là lịch sử, đều bị gián đoạn.

Phạm vi là một nhóm đọc riêng của luồng `sim_e2e_20261215` trong WSL `GO-MO-P0`. V1 hiện hữu vẫn phục vụ như cũ. T06 là phép thử độ bền bắt buộc của P6. Không có mã cấp quyền công bố cho pipeline thật, kích hoạt P8, sửa cấu hình nguồn, commit offset Kafka hoặc khởi động lại dịch vụ đang chạy.

## Đọc tiến độ từ Windows

Chạy tại thư mục dự án. Lệnh đầu chỉ đọc bằng chứng, kể cả khi WSL đang tắt.

```powershell
python -B -m lambda2.p7.status
python -B -m lambda2.p7.recheck
python -B -m unittest lambda2.p7.test_ledger lambda2.p7.test_gates lambda2.p7.test_publication lambda2.test_phases lambda2.p6.test_accept
Get-Content tests/runtime/lambda2_a18/p7d/progress.json
```

Mỗi phiên có thư mục bằng chứng riêng tại `tests/runtime/lambda2_a18/<mã>`, kho Linux tại `/var/lib/gomo/v2/<mã>`, HDFS tại `/gomo/v2/<mã>`, MySQL và Hive tại `gomo_<mã>`. Chỉ tiến trình chạy bài thử có quyền ghi trong kho P7 tương ứng. Tài khoản API MySQL chỉ được đọc. Hai cổng cục bộ 29771 và 29772 chỉ mở trong bước có kiểm thử HTTP.

| Bước | Điều kiện được kiểm | Bằng chứng |
|---|---|---|
| Chuẩn bị | Kiểm tra bản sao, nhóm dịch vụ, M17, cổng, dung lượng, dữ liệu P6 và 60 phút đầu | 00-preflight, 01-prepare |
| M11 | Khớp từng khóa và tổng ngày, từng cửa sổ 5, 15, 30, 60 phút, HTTP qua biên giờ. Chốt 180 phút trước W3 | 02-w1, 02-aligned, w1.jsonl |
| G06 | Dựng trục 12 khung, ghim checkpoint, so dự báo trực tiếp và bản lắp ghép qua M16, đọc lại phiên cũ | 03-forecast, forecasts.jsonl |
| G07 | Ghim ID trong sổ, đọc ORC, đăng ký Hive rồi đăng ký lại, kiểm chứng marker và lưới. Kiểm tra đường đọc của 5 ID qua HTTP | 04-archive, ledger |
| Batch và M08 | Chuyển nguồn báo cáo và đối chiếu M11 cùng thế hệ, giữ phiên trước khi thiếu giờ, bù giờ trễ, ghép ngày Madrid | comparison, 05-batch, batch.jsonl, day |
| M03, G01, M07 | Đối chiếu snapshot, từng offset và nội dung Raw. Bốn timer riêng kiểm tra chạy bù và thử lại sau khi mất xác nhận | 06-snapshot, 07-raw, tick-*.json, 08-jobs |
| Quay lui | Đọc lại hai kho, đảo thứ tự trên bản sao sổ, thử đóng băng riêng đường sửa đổi, kiểm tra dịch vụ | return, isolation, 09-rehearsal |

Tên bằng chứng không ghi phần mở rộng dùng `.json`. Mỗi bước đọc điều kiện PASS của đúng mã phiên và chế độ đồng hồ. Sổ SQLite ghim thế hệ trong một giao dịch. `switches.jsonl` lưu mốc UTC sự kiện, khóa, phiên nguồn và vị trí. Các vị trí W1 là bộ đếm phát lại. Offset Raw gốc nằm riêng trong `07-raw.json`. Tham số lưu giữ và dung lượng của phép thử khả năng đọc bù chỉ dùng để thử quy tắc. Phải đo lại backlog, tốc độ, tuổi bản tin và giới hạn Kafka đang dùng trước khi xem xét chuyển thực.

## Đường chạy

- `p7a` phát lại nhanh. Dùng mã mới cho mỗi lần tái lập, đặt `P7_CLOCK=replay`, chạy lần lượt `preflight prepare exercise align forecast archive batch intake verify` qua `bash lambda2/p7/run.sh <bước>` trong WSL bản sao với `P7_RUN` khớp `p7[a-z][a-z0-9]{0,6}`. Dừng khi có lỗi. Giới hạn từng dịch vụ bằng systemd với CPUQuota 75%, IOWeight 15, MemoryMax 1550M.
- `p7d` theo thời gian thực trên cùng loại dữ liệu cố định. Có hai tiến trình Windows. Tiến trình đầu chạy W1 trong tối đa 80 phút. Tiến trình thứ hai chờ W1 đủ 3.600 giây, sau đó chạy các bước còn lại trong tối đa 27 giờ. G06 cách nhau 15 phút, Batch bắt đầu ở đầu giờ UTC và theo dõi 86.400 giây. Lịch không tự cấp quyền chuyển thật. Xem `host.log`, `follow.log`, `stages.log` và `batch-progress.json` khi bước tương ứng bắt đầu.
- Muốn chạy lại theo thời gian thực, dùng một mã hoàn toàn mới, ví dụ `p7new`. Chạy `python -B lambda2/p7/observe.py p7new` và `python -B lambda2/p7/observe.py p7new --follow` trong hai cửa sổ PowerShell tại thư mục dự án sau khi thư mục phiên mới đã xuất hiện. Không chạy hai phiên cùng chế độ đồng thời.
- Giữ máy cắm điện và nắp mở. Windows chỉ nhận yêu cầu ngăn ngủ do không hoạt động trong thời gian thử. Tắt màn hình vẫn được. Đóng nắp, ngủ thủ công hoặc mất điện có thể làm mất tính liên tục. Khi quá hạn, có khoảng trống hoặc M17 lỗi, giữ lại lần thử và điều tra. Không cộng dồn thời gian giữa hai lần.
- Để dừng riêng P7 ở lần kiểm tra tiếp theo, tạo tệp `tests/runtime/lambda2_a18/p7d/stop`. Nếu đang ghi một lô, chờ thao tác hiện tại kết thúc. Không dừng WSL, Kafka, MySQL, Hive hoặc T06.

## Đối chiếu độc lập và kiểm tra thời gian

Phiên phát lại bổ sung `p7x` sử dụng CPUQuota 45%, IOWeight 10, MemoryMax 1450M. Trong khi W1 của `p7d` chạy, [bộ giới hạn](budget.py) kiểm tra tải đĩa và mẫu W1 mới nhất trước các lô đồng bộ, dự báo, đăng ký và đọc Raw. Nó chờ ngoài giao dịch, chỉ cho phép bắt đầu các thao tác này ở giây 10–47 của phút đo đã có mẫu tốt. Không can thiệp vào dịch vụ dùng chung. Giới hạn này áp dụng riêng cho `p7x`.

Lệnh `recheck` kiểm tra thêm `p7x` khi đã có kết quả cuối. Lệnh đối chiếu danh mục G07, số liệu trả về qua M11, bốn biên nhận timer và thời điểm sửa marker với sổ. `status` hiển thị số HTTP của bước W1 trong `requests` và tổng các phiên đã đóng trong `closed_http_requests`. Trường `handoffs` kiểm tra các lần bàn giao đã có nhật ký M17, gồm 21 vị trí V1 và 24 vị trí V2. Khi kết thúc phải có đủ các bước từ G06 đến M07. Chỉ đối chiếu W1 trong nhật ký này nếu bước đó đã ghi vị trí từ đầu.

Lệnh `status` đọc các mẫu phút, vị trí từng partition và SHA-256 thay vì chỉ lấy số phút cuối cùng. Mục `w1_check` kiểm tra thời điểm công bố tính từ mốc chuyển. Nếu phiên đã kết thúc, lệnh kiểm tra cả bằng chứng HTTP. Mục `supplemental` liệt kê kết quả lịch sử và khởi động lại. Lệnh `recheck` dựng sổ trong thư mục tạm, phát lại 14 quyết định đã ghi của `p7a` và so dữ liệu `p7day` với `p7proof`. Không khởi động WSL.

Ngày 09/01/2022 có đủ 4.418 cảm biến và 96 mốc cho mỗi cảm biến. [Bộ trích xuất](extract.py) quét toàn bộ tệp đầu vào với giới hạn tốc độ, ghi mã băm nguồn và ngày trích. [Bộ kiểm tra ngày](history_day.py) chuẩn hóa trường dữ liệu, kiểm tra khóa, ghi ORC vào vùng lịch sử riêng, chạy SQL báo cáo P5 trên Hive rồi đối chiếu bằng M08. [Bộ kiểm tra G07 và M07](confirm.py) dùng dữ liệu dự báo được tạo lại, sổ sao chép và marker riêng. Kết quả chi tiết nằm trong [biên bản](NGHIEM_THU.md).

Khi chạy theo thời gian thực, giữ các bằng chứng `p7day` nguyên vẹn. Bước Batch kiểm tra lại mã băm và từng giờ của luồng lịch sử vào `history-hours.jsonl`. Sổ chuyển chỉ áp dụng cho luồng mô phỏng. Sau mỗi bước tiếp theo, `handoff-checks.jsonl` lưu riêng 45 vị trí Kafka do M17 báo cáo và các bộ đếm phát lại. Không dùng vị trí Kafka của một luồng để ghi sang luồng khác.

## Giới hạn nghiệm thu

Đây là diễn tập với kho dữ liệu và bộ đọc riêng. P7 tái dùng dữ liệu đã chốt P2–P6. Phần mở rộng W3 dịch nhãn thời gian của 4 khung có thật. Ngày mô phỏng dùng 3 giờ lặp 8 lần. Luồng kiểm chứng độc lập dùng 24 giờ khác nhau từ CSV, không thay thế thời gian quan sát. M03/G01/M07 kiểm chứng ranh giới, sổ chạy và marker trên dữ liệu đã lưu. Thử lỡ lịch bằng cách bỏ nhịp trong bộ quét riêng. Các timer, consumer và Dashboard dùng chung vẫn nguyên trạng. Ngay cả khi theo dõi đủ thời gian, vẫn cần T06 liên tục, dữ liệu đại diện và quyết định chuyển riêng trước khi công bố thật.

