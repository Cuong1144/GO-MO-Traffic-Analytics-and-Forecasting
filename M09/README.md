# M09 · Khôi phục số đo bằng Graph WaveNet

[M09](batch.py) dùng Graph WaveNet để ước lượng số đo thiếu trong các giờ đã qua. [M10](../M10/README.md) dự báo các mốc tương lai. Lượt V2 có đủ 180 phút mô phỏng nên không đánh giá M09.

## Kết quả thử trên dữ liệu che có chủ đích

Trên mẫu 24 cảm biến, nội suy tuyến tính có MAE thấp hơn Graph WaveNet. Cả hai đều điền được toàn bộ ô đã che. Cần phân biệt tỷ lệ điền với độ chính xác.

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

## Từ Clean đến dữ liệu khôi phục

Gửi một JSON qua `M09/run.sh run --request <tệp JSON hoặc đường dẫn HDFS>`. Trường `target_start`, `target_end` và `cutoff` là nhãn giờ Madrid trên lưới 15 phút. Biên cuối của phạm vi đích và `cutoff` đều là cận loại trừ. `as_of` là thời điểm chốt dữ liệu có độ lệch UTC, dùng để kiểm tra thời điểm công bố manifest Clean và metadata. Với lô hồi cứu, truyền thời điểm công bố thực tế làm `as_of` và giữ `cutoff` ở mốc đo lịch sử. `sources` ghi từng đường dẫn `_CLEAN_READY` cùng `clean_version`. `model_version` chọn gói dưới `/gomo/models/graph_wavenet`. Xem [cách đọc yêu cầu](orchestration.py).

M09 ghim byte ORC trước khi đọc bằng Hive, đối chiếu khóa trên lưới, giữ giá trị 0 hợp lệ với mặt nạ 1 và lưu lý do cho các ô khác. Nếu metadata có lịch vận hành, ô phải nằm trong lịch. Với bằng chứng quan sát, mốc phải từ lần quan sát hợp lệ đầu tiên trong tháng trở đi và khoảng thiếu phải có quan sát gốc chặn hai đầu trong ngữ cảnh Clean được duyệt. Cửa sổ dài 16 mốc, dừng ở nhãn đổi giờ hoặc giờ chưa có Clean đã ghim. M09 chỉ xét chuỗi thiếu từ 1 đến 4 mốc với tối đa 4 cảm biến thiếu đồng thời. Khoảng đích tối đa 96 mốc mỗi lô.

| Trạng thái trả về | Cách đọc |
|---|---|
| `published` | Có `recovery_id`, vị trí ORC và `ready`. Các bản ghi chỉ bao gồm những ô đích đủ điều kiện. |
| `no_candidates` | Lô hợp lệ có 0 ứng viên theo các quy tắc trên. |
| `skipped` | Thiếu phân vùng Clean đã xác minh, thiếu cửa sổ ngữ cảnh hoặc toàn đích thuộc nhãn đổi giờ. |
| Mã thoát khác 0 | Phiên bản, dữ liệu hoặc bước xác minh công bố lỗi. Lý do ghi ở stderr. |

Điểm đọc cho Plan Analytics là `M09/run.sh verify-ready --marker <đường dẫn _RECOVERED_READY>`. Lệnh kiểm tra manifest, SHA-256 các tệp ORC và checksum của bằng chứng `prepared` ở bản công bố quy tắc 2. M06 dùng bằng chứng này để xác nhận mốc được kỳ vọng khi thêm một dòng hoàn toàn vắng. [Hợp đồng M06](../M06/README.md).

[Chuẩn bị](prepare.py) · [Huấn luyện](train.py) · [Xác minh và công bố](release.py) · [Gói mô hình](runtime/go-mo-model/)

## Tái lập gói mô hình

Chạy trong PowerShell tại thư mục gốc. Bước lấy mẫu dùng ripgrep; dùng thư mục đầu ra mới khi chạy lại.

```powershell
python -B M09/sample.py --output M09/runtime/sample-rerun
wsl -d GO-MO -u gomo --cd /mnt/d/ML/BTLBigdata -- /opt/gomo/recovery/current/bin/python -B -m M09.train --dataset M09/runtime/sample-rerun --output M09/runtime/model-rerun
wsl -d GO-MO -u gomo --cd /mnt/d/ML/BTLBigdata -- bash M09/run.sh publish-model --model-dir M09/runtime/model-rerun
wsl -d GO-MO -u gomo --cd /mnt/d/ML/BTLBigdata -- bash M09/run.sh init
```

## Kiểm thử trên cụm

```powershell
wsl -d GO-MO -u gomo --cd /mnt/d/ML/BTLBigdata -- bash -lc 'source M00/env.sh; /opt/gomo/recovery/current/bin/python -B -m M09.check_cluster --sample M09/runtime/go-mo-sample/2024.csv --model-dir M09/runtime/go-mo-model --evidence M09/runtime/acceptance'
```
