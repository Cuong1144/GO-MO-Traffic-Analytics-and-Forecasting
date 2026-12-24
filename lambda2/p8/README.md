# P8 · Diễn tập trên bản sao GO-MO-P0

> Tài liệu diễn tập trên P0 trước đây. Máy GO-MO-P0 đã được gỡ. Xem [kiến trúc hiện hành](../../PHAN_RA_KIEN_TRUC_GO_MO.md) và [lệnh khởi động V2](../../V2_CA_NHAN.md). Các lệnh P0 dưới đây chỉ dùng để tra cứu lịch sử.

[Vận hành thường trực](resident/README.md) · [Nghiệm thu phục hồi](resident/NGHIEM_THU.md)

[Biên bản e2e2 và điều kiện đóng P8](e2e/NGHIEM_THU_TU_DONG.md) ghi kết quả từ danh mục CSV mới, G01–G08, timer M07, M17 trực tiếp đến Dashboard. Kiểm tra lại bằng `python -B -m lambda2.p8.e2e.review e2e2`. Vẫn giữ V1.

**Ngày 20/12/2026** · [Đợt p8d1 và hướng dẫn chạy lại](NGHIEM_THU_PHU_THUOC.md) đã xác minh 22 giờ ngoài phạm vi bài thử, kiểm tra đường đọc độc lập, đo tối ưu và dọn tệp tạm. Đối chiếu ngoại tuyến bằng `python -B -m lambda2.p8.review_branch p8d1`. [Kết quả p8s2](NGHIEM_THU_RUT_GON.md) đạt phạm vi rút gọn. Chưa đủ điều kiện ngừng công cụ cũ.

## Đối chiếu lại và chạy thử

Từ thư mục dự án trên Windows, hai lệnh sau kiểm tra ngoại tuyến và không tạo lại phiên.

```powershell
python -B -m lambda2.p8.certify p8s2
python -B -m unittest -v lambda2.p8.test_certify lambda2.p8.test_laptop lambda2.p8.test_prepare
```

Để chạy lại trên đúng bản sao đang hoạt động, dùng mã chưa có ở cả hai nơi lưu. Ví dụ sau dùng `p8s3`.

```powershell
powershell.exe -NoProfile -File lambda2/p8/rehearse.ps1 -Run p8s3
```

[Bộ chạy](rehearse.ps1) kiểm tra dữ liệu nền và lịch, sau đó gọi đích danh GO-MO-P0. Từng bước dùng một dịch vụ tạm thời gian tối đa 300 giây, trọng số CPU và I/O thấp. Cần đúng dịch vụ và vị trí đã ghim tại `p6sb2`, không có cảnh báo M17, còn trên 12 GiB ở cả hai ổ và trên 1.800.000 KiB RAM khả dụng. Nếu dịch vụ đã khởi động lại, xác minh lại mốc cơ sở trước khi chạy. Không tự sửa PID trong biên bản. Cổng thử 39092, 39093 và 28770 phải trống. Các thư mục mới là `tests/runtime/lambda2_a18/<mã>` và `/var/lib/gomo/v2/<mã>`. Giữ thư mục thử để tra cứu.

Muốn ngừng phép thử tại điểm kiểm tra tiếp theo, tạo tệp `stop` trong đúng thư mục kết quả của mã phiên. Khi dừng, giữ biên bản đã ghi, không ghép mẫu hoặc dùng lại thư mục. Không dùng lệnh tắt WSL hay dừng stack. [Bộ hậu kiểm](certify.py) đối chiếu mã và đầu vào đã ghim, hai mốc dịch vụ từng bước, lịch Oozie, kết quả và biên bản đã lưu. Lệnh chạy mới không cấp quyền chuyển luồng.

**Nghiệm thu rút gọn trên laptop.** Chạy `python -B -m lambda2.p8.laptop --save` tại gốc dự án. [Tiêu chí và mã phiên](../p6/DE_XUAT_T06_LAPTOP.md) phân biệt quan sát 30 phút trên bản sao với một tuần sau chuyển thật. Các lệnh phía dưới giữ cách kiểm tra thời gian đầy đủ cho môi trường luôn bật.

Để xem các giờ thiếu của đúng lịch lịch sử `gomo-quarter-hour`, xem [kết quả p8s2](../../tests/runtime/lambda2_a18/p8s2/markers.json). Với phiên mới đã có `coordinator.json` và chưa có `markers.json`, chạy `wsl.exe -d GO-MO-P0 -u root -- /usr/bin/python3 -B -m lambda2.p8.markers p8s3`. Công cụ chỉ đọc lịch và metadata HDFS. Dùng múi giờ Europe/Madrid khi tính đường dẫn Raw. Kiểm thử Windows cần dữ liệu múi giờ IANA, ví dụ gói tzdata.

**HOLD khi chuyển thật.** V1 giữ quyền công bố. [Biên bản chuẩn bị ngày 19/12](NGHIEM_THU.md) · [Kế hoạch 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md#L147) · [Kịch bản thử và quay lại](KICH_BAN.md).

## Tái lập trên Windows

Chạy tại thư mục dự án bằng Python 3.10 trở lên với dữ liệu bản sao `tests/runtime/lambda2_a18` đã có. Các lệnh này dùng thư viện chuẩn. Không cần bật WSL, phát tải hoặc mở kết nối dịch vụ.

```powershell
python -B -m unittest -v lambda2.p8.test_prepare
python -B -m lambda2.p8.prepare
```

Lệnh thứ hai tạo một thư mục mới theo giờ UTC trong `tests/runtime/lambda2_a18/p8prep`. Lệnh kiểm tra mã băm của bản sao V1 và tệp gốc, đọc bằng chứng của hai lượt T07 cùng cặp T06 và P7 tương ứng, rồi phát lại sổ `p7x` trong SQLite tạm. Sau [lần phục hồi](../p6/PHUC_HOI_P6F_P7E.md), cặp `p6f` và `p7e` được kiểm tra riêng với mốc khởi động mới. Giữ bằng chứng `p6e` và `p7d` riêng biệt. Không ghép thời lượng giữa các phiên.

| Tệp | Ý nghĩa |
|---|---|
| summary.json | Trạng thái tại thời điểm đọc, khoảng trống quan sát, bằng chứng đã kiểm tra và các điều kiện còn thiếu |
| inventory.json | Tệp, số dòng và loại phụ thuộc đã xác định trong `anchors`. `references` là kết quả tìm theo tên, gồm cả kiểm thử, chú thích và tham chiếu lịch sử. Đường dẫn `Mxx/` tương đối với `v1/`, `lambda2/` tương đối với dự án |
| baselines.json, delta.json | Tính lại P50, P95, P99 từ mẫu HTTP, số đo tài nguyên và hiệu giữa hai lần lặp cùng cấu hình. Đơn vị độ trễ HTTP là ms, thời gian sẵn sàng và CPU là giây, RAM là MiB |
| monitor.json | Các vị trí M17 nếu mẫu cuối còn mới. Mẫu quá 90 giây hoặc vượt giờ máy đọc trên 30 giây bị loại. Đây là quy tắc phòng ngừa của công cụ ngoại tuyến |
| recovery_template.json | Mẫu trống cho số liệu đọc bù. Nếu không còn mẫu mới, cả mốc và offset đều để trống. Không tự dùng thông số của bài phát lại |

## Kiểm tra dữ liệu thu sau này

Dùng thư mục riêng `tests/runtime/lambda2_a18/p8prep/<mã>` cho mỗi tình huống. Tên chỉ gồm chữ và số ASCII, dấu gạch ngang, gạch dưới. Lệnh sau minh họa tên hồ sơ khi đã thu đủ dữ liệu. Dữ liệu thiếu hoặc sai trả mã thoát 2. Kết quả đánh giá chỉ dùng để xem xét. Công cụ không cấp quyền, đổi tuyến, dừng dịch vụ hay xóa dữ liệu.

```powershell
python -B -m lambda2.p8.review compare thu_01
python -B -m lambda2.p8.review budget thu_02
python -B -m lambda2.p8.review week thu_03
python -B -m lambda2.p8.review expiry thu_04
```

- **compare** cần hai thư mục `before` và `after`, mỗi bên có `t07.json`, `readiness.json`, `parity.json`, `services.json`, `http-ms.json` theo cấu trúc [T07](../p6/tune.py). Tệp `settings.json` chứa hai đối tượng `before` và `after` ghi cùng bộ tham số, chỉ thay một giá trị. Ghi đầy đủ cấu hình thực tế cho mỗi bên. Phép so kiểm tra mã nguồn bộ đo, phiên dự báo, trục dữ liệu, mẫu HTTP, kết quả và dịch vụ. Tự khai cấu hình chưa đủ chứng minh đã áp dụng. Kiểm tra thêm nhật ký cấu hình, độ trễ ghi, khóa DB và đầu ra của đúng khối được tối ưu.
- **budget** đọc `recovery.json` theo mẫu đã tạo. Dùng Unix giây cho `measured_at` và `checkpoint` của cùng đợt đo, lệch tối đa 30 giây theo quy ước của công cụ. Cần 21 vị trí V1 và 24 vị trí V2. Xác minh tên nhóm, topic, partition, offset đầu, offset kế tiếp đã cam kết và cuối log ở broker trước khi điền. `arrival_rps` là tốc độ đến cao, `service_rps` là tốc độ xử lý bền vững thấp, cùng đơn vị bản ghi/giây. `write_Bps` là byte ghi/giây, `retained_bytes` và `limit_bytes` tính theo partition. Dùng tuổi bản tin chưa đọc cũ nhất và thời hạn hiệu lực theo giây. Tính thêm bản tin đến trong thời gian tạm dừng và khởi động. Chọn biên nhỏ nhất sau khi trừ thời gian đọc bù và dự phòng. Mô hình bảo thủ này cần đối chiếu lại với đĩa trống, vòng đời segment và cấu hình broker tại thời điểm thực hiện.
- **week** đọc `week.json` có `cut` là mốc chuyển toàn luồng cuối cùng, `max_gap_s` theo nhịp giám sát đã thống nhất và mảng `samples` tăng dần. Mỗi mẫu cần `at` và `cut` dạng Unix giây, cùng `stream`, `mode=wall`, `scope=whole_stream` và bốn giá trị boolean `healthy`, `fallback_verified`, `high_load`, `madrid_rollover_verified`. Hai cờ đầu phải đúng xuyên suốt. Hai cờ sau cần bằng chứng tải cao và tổng ngày qua nửa đêm Madrid. Đối chiếu với log gốc trước khi ký. Tính từ mẫu hợp lệ đầu tiên sau chuyển, không cộng thời gian phát lại hoặc ghép phiên.
- **expiry** đọc `expiry.json` có `stream`, `at` và mảng `rows`. Mỗi dòng khai báo `stream`, `kind`, `verified`, `backup_verified`, `pending`, `retry`, `open_window`, `fallback_needed`, `dedup_until` và `expires`. Chỉ đếm ứng viên `temporary` đủ bằng chứng, đã hết hạn và hết thời gian chống trùng. Thiếu trường thì giữ lại. Không xuất danh sách đích xóa.

Bộ kiểm tra dùng dữ liệu mô phỏng để xác minh các nhánh từ chối. Chưa có phép đo bảy ngày sau chuyển, thử tăng tải mới hoặc xác minh xóa an toàn.
