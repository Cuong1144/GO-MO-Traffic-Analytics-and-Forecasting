# Kiểm thử liên kết M00–M04

> Để kiểm tra V2 cá nhân sau khi gỡ P0, xem [hướng dẫn nghiệm thu](../V2_CA_NHAN.md) và [bảng kết quả](../PHAN_RA_KIEN_TRUC_GO_MO.md#kafka-tests). Các bước M00–M04 bên dưới thuộc bản nền.

Chạy trên Windows có PowerShell 7, Python, g++ và ripgrep. Distro `GO-MO` cần có môi trường M00 và snapshot Sensors đã được M03 công bố.

```powershell
pwsh -File tests/run_m00_m04.ps1
```

Bộ kiểm thử dùng hai giờ `00` và `01` ngày 01/01/2022 trích từ toàn bộ CSV Traffic 2022 và toàn bộ CSV Sensors.

| Bước | Điều kiện đạt |
|---|---|
| M00 | Ghi đọc HDFS, chạy YARN, Flume, Sqoop, Hive, Pig và Oozie |
| M01 | Bốn nhóm kiểm thử schema và trình khảo sát CSV đạt. Các tiêu đề nguồn khớp từ điển dữ liệu. |
| M02 | Hai lô mới qua Flume và khớp từng dòng với CSV. Lần phát lại nhận diện được tệp đã có. Chương trình từ chối lô có nội dung khác cho cùng phân vùng. |
| M03 | Kiểm tra lại snapshot MySQL và xuất một bản Sqoop mới. Số dòng, tập ID và từng trường dữ liệu khớp CSV. |
| M04 | DDL External Table đọc được hai nguồn vừa nhập. Hive kiểm tra số dòng, khóa trùng, cờ nội suy, dấu phẩy trong tên và chỉ chọn đúng một phân vùng khi lọc một giờ. |

Lần chạy tích hợp tạo một cơ sở dữ liệu Hive `gomo_it_…` và dữ liệu dưới `/gomo/m00_m04_checks/` để có thể đối chiếu sau kiểm thử. Các bảng Raw chính của dự án nằm trong `gomo_raw`. Nhật ký được lưu trong `tests/runtime`.

## Kết quả ngày 07/12/2026

- M00 đạt 7/7 phép thử và M01 đạt 4/4 nhóm kiểm thử. [Nhật ký M00](runtime/m00.log) · [Nhật ký M01](runtime/m01.log).
- Flume phát hai lô, ghi đúng 35.344 dòng và nhận diện được cả hai lô khi chạy lại. Bài thử đưa thêm một dòng trùng vào lô đã công bố bị từ chối.
- Sqoop xuất mới 5.258 cảm biến và khớp toàn bộ dữ liệu nguồn. Snapshot Sensors đã công bố được dùng lại khi chạy lại M03.
- Hive nối được 35.344/35.344 bản ghi Traffic, có 35.344 khóa Traffic duy nhất và chỉ đọc một phân vùng khi lọc một giờ. Hive giữ 131 cờ `010` và đọc đúng 313 tên có dấu phẩy. [Nhật ký tích hợp](runtime/integration.log).
- Dữ liệu thử lưu trong `gomo_it_8e17f812cd57` và `/gomo/m00_m04_checks/8e17f812cd57` trên GO-MO.
