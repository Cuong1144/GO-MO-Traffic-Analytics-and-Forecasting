# P7 · Biên bản diễn tập chuyển quyền trên GO-MO-P0

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

Ngày 19/12/2026, giờ Việt Nam. **Đạt diễn tập chức năng, đang chờ nghiệm thu thời gian thực. V1 giữ quyền phục vụ.** [Kế hoạch chuyển đổi 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md) và [cách xem tiến độ, dừng riêng P7](README.md).

## Phiên p7x trên bản sao

Kết quả toàn phiên và kiểm tra lại độc lập xác nhận đủ bảy lần chuyển theo thứ tự và bảy lần quay lui trên bản sao sổ. Tám phiên HTTP ghi 1.070 lượt thành công, không có lỗi. Chỉ nhóm đọc thử nghiệm thay đổi nguồn.

| Bước | Bằng chứng và kết quả |
|---|---|
| W1 | 60 phút sự kiện với 266.340 khóa, 173 lượt HTTP, phát lại trong 62,57 giây. Đồng bộ đến phút 180 sau khi kiểm tra lại checksum trên ba kho. |
| G06 và G07 | Bốn lượt dự báo mới, 213.072 điểm. Danh mục G07 giữ bản dự phòng cho cả 5 ID. Bốn ID cũ tiếp tục đọc từ V1. ID mới nhất có 53.268 điểm trên Hive, thử đăng ký lại giữ nguyên marker. |
| Batch và M08 | Đối chiếu qua M11 trên 3 giờ nguồn đã lưu, 53.268 vị trí cảm biến theo khung giờ, sai lệch từng giờ bằng 0. Kiểm tra bản ghi SQLite và MySQL, sau đó đọc lại qua HTTP cả trước, sau chuyển và khi quay lui. Ngày Madrid phát lại dùng 3 giờ lặp 8 lần, giữ báo cáo trước khi thiếu giờ và bù đúng giờ đến muộn. |
| M03, G01 | 5.258 cảm biến và 803.459 bản ghi Raw trên ba partition khớp nội dung và offset. |
| M07 | Bốn lần kích hoạt systemd riêng theo lịch rút ngắn. Bỏ một nhịp, mô phỏng mất xác nhận, chạy bù và mở lại bộ quét. Số lần xử lý ba giờ lần lượt là 1, 2, 1. Ba marker giữ nguyên thời điểm sửa sau khi phát lại. |
| Quay lui và hồi quy | Sổ quay lui giữ đủ 5 ID và nguồn đối soát. Thử khóa riêng Batch khi V1 không thể biểu diễn bản sửa. 57 bài V1 và 40 bài Windows đạt. 19 dịch vụ V1 và các tiến trình dùng chung khớp mốc đầu. |

## Kiểm tra bổ sung

| Hạng mục | Kết quả và bằng chứng |
|---|---|
| Ngày lịch sử | Tệp nguồn và SHA-256 trích ngày 09/01/2022 theo Europe/Madrid từ `data/traffic_data_2022.csv`. Kiểm tra khóa cho thấy 4.418 cảm biến × 96 mốc = 424.128 dòng. Không thiếu metadata. Có 27 ID ngoài mô hình và 48 ID mô hình vắng mặt trong ngày, nên không thay trục G05. |
| Hive và M08 | 6 bảng khớp với quy tắc kiểm tra độc lập M08. Có 424.128 dòng biến động, 424.128 dòng mức giao thông, 164 bất thường, 4.418 nhóm cảm biến, 1 đợt ùn tắc, 75 dòng độ phủ. Đã cộng lại 24 giờ cho từng chỉ tiêu và so tham chiếu với Hive. Không chạy Pig lần mới trên ngày lịch sử này. |
| G07 | Bộ ghép G07 nhận lại 27 phần đảo thứ tự và một phần gửi trùng. ORC khớp từng byte với tệp HDFS của `p7a`. Từ chối thiếu phần cuối và trường hợp lấy phần trùng thay phần bị thiếu. |
| M07 | Mở lại bộ quét sau khi bỏ một nhịp và thử mất xác nhận. Đọc lại manifest, checksum và thời điểm sửa của cả 3 marker. |
| Quyền công bố | Phát lại sổ quyết định trong SQLite tạm, xác minh 7 lần chuyển và 7 lần quay lui, 6 điểm lưu trạng thái. Các kiểm tra mới chặn ID ngoài danh mục, offset hở hoặc trùng, sai snapshot và marker thiếu. |
| Hồi quy | 57 kiểm thử trên V1 bản sao và 34 kiểm thử trên Windows đều đạt, gồm cả các ca từ chối sai thời lượng, mất nhịp và ngày đổi giờ 23/25 giờ. |

Quay lui trên bản sao sổ theo thứ tự M07 → G01 → M03 → Batch/M08 → G07 → G06 → W1. Sau đối chiếu cả hai kho, cả 5 ID dự báo vẫn đọc được. Trường hợp V1 không thể biểu diễn sửa đổi được thử bằng cách khóa công bố Batch/M08 và giữ số liệu đã xác minh. Kết quả tổng hợp giữ cả lỗi quan sát, không cấp quyền chuyển thật.

Đọc lại sau phục hồi đã đạt. Cả 45 vị trí V1 và V2 khớp trước và sau khi mở lại, không có tồn đọng. Đã kiểm tra sổ chuyển quyền, 180 phút W1, 5 ID dự báo, 803.459 bản ghi Raw và 3 marker. P7d đã nạp đủ 60 phút nền. Theo dõi W1 bắt đầu lúc 14 giờ 23 ngày 19/12. Sớm nhất lúc 15 giờ 23 mới có thể xét đủ thời lượng cho bước này.

[Gián đoạn p7e](../p6/PHUC_HOI_P6F_P7E.md) · [Kết quả rút gọn](../p6/NGHIEM_THU_RUT_GON.md)
