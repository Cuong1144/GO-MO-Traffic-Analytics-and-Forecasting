# M09 · Khôi phục số đo bằng Graph WaveNet

> M09 là quy trình khôi phục riêng. Lượt e2e4355 dùng đủ 180 phút mô phỏng và không đánh giá chất lượng M09. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

M09 nhận các manifest `_CLEAN_READY` đã xác minh, ghim snapshot cảm biến và phiên bản hồ sơ khả năng đo, tạo lưới bằng Hive trên Tez, suy luận bằng Graph WaveNet trên CPU rồi công bố ORC Snappy. Gói mô hình hiện dùng 24 cảm biến và hai chỉ số `traffic_intensity` và `sensor_occupancy`. [Mã mô hình](../M05/graph_wavenet.py) · [Quy tắc nguồn](../M01/quality_rules.md).

## Huấn luyện và đánh giá

Mẫu gồm 129.024 dòng CSV GO-MO nguyên bản. Chọn 24 ID đầu theo thứ tự số trong nhóm có ít nhất 80% mốc lịch là quan sát hợp lệ cho cả hai chỉ số ở bốn tháng thuộc tập train. Scaler lưu trung bình, độ lệch chuẩn và số quan sát theo cặp cảm biến–chỉ số. Cặp hằng số dùng độ lệch chuẩn bằng 1. Mọi giá trị đệm đi cùng mặt nạ, và cửa sổ huấn luyện giữ thứ tự cảm biến cố định. [Manifest mẫu](runtime/go-mo-sample/dataset.json) · [Scaler](runtime/go-mo-model/scaler.json).

| Tập | Khoảng ngày Madrid được lấy mẫu, tính ngày đầu và loại ngày cuối |
|---|---|
| Train | 01–08/01 và 01–08/07 của cả 2022 và 2023 |
| Validation | 08–15/01 và 08–15/04 năm 2024 |
| Test | 08–15/07 và 08–15/10 năm 2024 |

Khảo sát lỗ trống từ 1 đến 4 mốc và 1 hoặc 4 cảm biến thiếu đồng thời. Mỗi kịch bản trong test có 42 cửa sổ đủ điều kiện. Cả hai phương pháp dự đoán trên cùng 4.200 lượt che ô gốc qua các kịch bản. MAE theo chỉ số chỉ tính trên các ô được che. Sai lệch theo giờ tính tổng phần sai lệch lưu lượng ở các ô bị che, chia 4 để đổi về lượt xe, rồi gộp theo giờ trong mỗi ca. [Kết quả theo kịch bản](runtime/go-mo-model/evaluation.json).

| Chỉ tiêu trên tập test | Graph WaveNet | Nội suy tuyến tính |
|---|---:|---:|
| MAE lưu lượng, xe/giờ | 249,12 | 149,53 |
| MAE độ chiếm dụng, điểm phần trăm | 3,07 | 1,71 |
| Tỷ lệ khôi phục ô đã che trong phép thử | 100% | 100% |
| MAE lệch tổng lưu lượng theo giờ, lượt xe | 201,69 | 107,81 |
| Sai lệch có dấu trung bình theo giờ, lượt xe | −59,94 | −9,82 |

Kết quả cho thấy nội suy tuyến tính có sai số thấp hơn trên mẫu này. Gói Graph WaveNet được đăng ký để chạy M09 theo yêu cầu. Nghiệm thu công bố được thực hiện trên vùng cô lập của cụm, với khoảng trống được tạo có chủ đích từ dữ liệu GO-MO. [Manifest mô hình](runtime/go-mo-model/manifest.json).

### Tái lập gói mô hình

Chạy trong PowerShell tại thư mục gốc. Bước lấy mẫu dùng ripgrep; dùng thư mục đầu ra mới khi chạy lại.

```powershell
python -B M09/sample.py --output M09/runtime/sample-rerun
wsl -d GO-MO -u gomo --cd /mnt/d/ML/BTLBigdata -- /opt/gomo/recovery/current/bin/python -B -m M09.train --dataset M09/runtime/sample-rerun --output M09/runtime/model-rerun
wsl -d GO-MO -u gomo --cd /mnt/d/ML/BTLBigdata -- bash M09/run.sh publish-model --model-dir M09/runtime/model-rerun
wsl -d GO-MO -u gomo --cd /mnt/d/ML/BTLBigdata -- bash M09/run.sh init
```

## Giao diện chạy lô cho M07

Gửi một JSON qua `M09/run.sh run --request <tệp JSON hoặc đường dẫn HDFS>`. Trường `target_start`, `target_end` và `cutoff` là nhãn giờ Madrid trên lưới 15 phút. Biên cuối của phạm vi đích và `cutoff` đều là cận loại trừ. `as_of` là thời điểm chốt dữ liệu có độ lệch UTC, dùng để kiểm tra thời điểm công bố manifest Clean và metadata. Với lô hồi cứu, truyền thời điểm công bố thực tế làm `as_of` và giữ `cutoff` ở mốc đo lịch sử. `sources` ghi từng đường dẫn `_CLEAN_READY` cùng `clean_version`. `model_version` chọn gói dưới `/gomo/models/graph_wavenet`. [Request của ca nghiệm thu](runtime/acceptance/request.json).

M09 ghim byte ORC trước khi đọc bằng Hive, đối chiếu khóa trên lưới, giữ giá trị 0 hợp lệ với mặt nạ 1 và lưu lý do cho các ô khác. Nếu metadata có lịch vận hành, ô phải nằm trong lịch. Với bằng chứng quan sát, mốc phải từ lần quan sát hợp lệ đầu tiên trong tháng trở đi và khoảng thiếu phải có quan sát gốc chặn hai đầu trong ngữ cảnh Clean được duyệt. Cửa sổ dài 16 mốc, dừng ở nhãn đổi giờ hoặc giờ chưa có Clean đã ghim. M09 chỉ xét chuỗi thiếu từ 1 đến 4 mốc với tối đa 4 cảm biến thiếu đồng thời. Khoảng đích tối đa 96 mốc mỗi lô.

Các truy vấn M09 cho lô nhỏ dùng 512 MiB cho Tez ApplicationMaster và 512 MiB mỗi task, với heap 320 MiB. Cấu hình đặt theo phiên Hive của M09 trên cụm một nút. [Mã Data Preparation](prepare.py).

| Trạng thái trả về | Cách đọc |
|---|---|
| `published` | Có `recovery_id`, vị trí ORC và `ready`. Các bản ghi chỉ bao gồm những ô đích đủ điều kiện. |
| `no_candidates` | Lô hợp lệ có 0 ứng viên theo các quy tắc trên. |
| `skipped` | Thiếu phân vùng Clean đã xác minh, thiếu cửa sổ ngữ cảnh hoặc toàn đích thuộc nhãn đổi giờ. |
| Mã thoát khác 0 | Phiên bản, dữ liệu hoặc bước xác minh công bố lỗi. Lý do ghi ở stderr. |

Điểm đọc cho Plan Analytics là `M09/run.sh verify-ready --marker <đường dẫn _RECOVERED_READY>`. Lệnh kiểm tra manifest, SHA-256 các tệp ORC và checksum của bằng chứng `prepared` ở bản công bố quy tắc 2. M06 dùng bằng chứng này để xác nhận mốc được kỳ vọng khi thêm một dòng hoàn toàn vắng. [Hợp đồng M06](../M06/README.md).

## Định dạng công bố

Đường dẫn mặc định là `/gomo/recovered/recovery_id=<sha256>/` và bảng ngoài `gomo_recovered.recovered_data`. Mỗi partition Hive `release_id` trỏ đến thư mục `data` của đúng bản công bố. Khóa trong mỗi phiên bản là `(sensor_id, entry_date, metric)`. ORC lưu giá trị khôi phục `DECIMAL(18,6)`, trạng thái, lý do, `clean_version` của ô đích, `model_version` và `recovery_id`. Cờ nguồn tiếp tục đọc từ Clean. Thư mục `prepared` đi kèm chứa lưới, giá trị nguồn, cờ, mặt nạ và lý do. Manifest lưu thêm các phân vùng ngữ cảnh, ngày chốt, snapshot, mã băm scaler, số dòng, mã băm tập dòng theo thứ tự khóa và SHA-256 từng tệp ORC.

M09 đối chiếu đầy đủ dữ liệu đọc lại từ ORC cùng codec và số dòng trước khi chuyển staging sang vị trí đích. Sau khi xác minh partition Hive trỏ đúng vị trí ORC, M09 ghi marker bằng đổi tên tệp HDFS. Consumer đọc bản công bố qua marker. Cùng đầu vào cho cùng `recovery_id`. Khi chạy lại, M09 tính lại ứng viên, đối chiếu checksum của bản đã có và hoàn tất marker nếu lần trước gián đoạn sau khi chuyển dữ liệu.

## Kiểm thử trên cụm

```powershell
wsl -d GO-MO -u gomo --cd /mnt/d/ML/BTLBigdata -- bash -lc 'source M00/env.sh; /opt/gomo/recovery/current/bin/python -B -m M09.check_cluster --sample M09/runtime/go-mo-sample/2024.csv --model-dir M09/runtime/go-mo-model --evidence M09/runtime/acceptance'
```

Kịch bản xây bốn giờ Clean trong vùng thử bằng M05 và xác minh cùng snapshot M03. Sau đó chạy lô M09 hai lần, kiểm tra trường hợp không có ứng viên, thiếu ngữ cảnh, Clean đến sau `as_of` và mã phiên bản Clean sai. [Mã kiểm thử tích hợp](check_cluster.py) · [Kiểm thử quy tắc và gói mô hình](test_m09.py).

Ngày 08/12/2026, M05 xác minh 383 dòng Clean từ 20:00 đến 00:00 ngày 08–09/07/2024 giờ Madrid. M09 công bố đúng 8 ô đích vào một tệp ORC Snappy, giữ hai số 0 hợp lệ và tính lại cùng checksum khi chạy lặp. `verify-ready` đối chiếu độc lập marker và tệp HDFS. Các ca `no_candidates`, thiếu ngữ cảnh, sai phiên bản và Clean đến muộn đều cho trạng thái dự kiến. Chín kiểm thử Python đạt. [Log Clean](runtime/acceptance/clean-verification.log) · [Kết quả nghiệm thu](runtime/acceptance/acceptance.json) · [Manifest kiểm tra lại qua HDFS](runtime/acceptance/ready-manifest.json).
