# M10 · Dự báo giao thông GO-MO

[Đánh giá M10 trên dữ liệu Madrid với 5 baseline, 12 mốc dự báo và phân tích lỗi](../benchmarks/m10/README.md)

> V2 dùng G05 để dự báo khi đủ W3. Đường chạy M10 theo manifest Clean bên dưới phục vụ xử lý theo lô. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

M10 chạy một lượt dự báo sau khi M07 xác minh đầu ra M05. Mô hình SparseGWN-STID dùng 12 mốc Clean cách nhau 15 phút để dự báo lưu lượng xe và độ chiếm dụng từ +15 phút đến +3 giờ cho từng cảm biến. [Sơ đồ điểm nối](../pipeline-go-mo-forecast.html)

## Đầu vào và thời điểm dự báo

- `--ready` là đường dẫn HDFS đến `_CLEAN_READY` do M07 ghi sau `verify-clean`. M10 lấy mốc cuối có đủ hai giá trị đo cho ít nhất một cảm biến thuộc checkpoint trong giờ mới nhất của marker.
- M10 tra catalog Clean của M07 khi cửa sổ trải sang các giờ trước, kể cả ngày trước. Các giờ ngữ cảnh phải cùng snapshot và phiên bản metadata, và phải được công bố chậm nhất lúc marker đích xuất hiện. M10 kiểm tra phiên bản manifest, số byte, SHA-256 và số dòng ORC trước khi dùng số đo.
- Các mốc được nạp theo thứ tự ID của checkpoint. Mốc thiếu một trong hai số đo được che bằng mặt nạ; manifest đầu ra ghi số ô quan sát được và các giờ ngữ cảnh thiếu. Lô dừng nếu giờ đích chỉ chứa ID ngoài checkpoint hoặc cửa sổ có nhãn giờ Madrid mơ hồ khi đổi giờ.
- M10 mặc định nạp `model_du_bao/best_model.pt` từ gốc dự án. Bản cập nhật ngày 09/12/2026 dùng checkpoint epoch 40, SHA-256 `053cd7a2383efb7185f36b40a0b7e63bfab8b974bf47ef3dddf8f23bbc5c0b83`. M10 nạp weights ở chế độ giới hạn và ghi SHA-256 của checkpoint vào từng bản công bố. Dùng `--checkpoint` để chọn tệp cụ thể. [Notebook mô hình](../model_du_bao/GOMO_Colab_All_In_One.ipynb)

## Chạy lô

Từ thư mục gốc trên máy có cấu hình Hadoop trong M00, cài các phụ thuộc vào môi trường Python dùng cho M10. CPU là thiết bị mặc định. Chọn `--device cuda` trên runtime PyTorch có CUDA và GPU khả dụng.

```bash
python3 -m venv .venv-m10
.venv-m10/bin/python -m pip install -r M10/requirements.txt

GOMO_FORECAST_PYTHON="$PWD/.venv-m10/bin/python" bash M10/run.sh run \
  --ready '/gomo/oozie/m07/runs/<workflow-id>/_CLEAN_READY' \
  --threads 1 --timings
```

Thay `<workflow-id>` bằng ID thật trước khi chạy. Dùng `--catalog` khi catalog M07 đặt ở vị trí khác. Khi thử trên cụm, có thể dùng một cặp `--root` và `--database` riêng để công bố kết quả vào vùng nghiệm thu.

Lệnh in một đối tượng JSON với `forecast_id`, `ready`, `origin`, `rows`, `sensors_with_history` và `reused`. Mã thoát khác 0 báo lượt chạy lỗi. Trong [workflow M07](../M07/workflow.xml) từ `v17-m10`, Shell Action `forecast-m10` gọi trực tiếp `M10.batch.run` sau `verify-clean`. M07 ghi `ready` thành `forecast_ready` trong `forecast.json` và dữ liệu của action. [Chọn checkpoint và kiểm tra kết quả](../M07/README.md#M0714--dự-báo-ngay-sau-verify-clean)

Trên GO-MO, `M10/run.sh` đọc Clean và kiểm tra sự tồn tại của tệp Forecast qua WebHDFS cục bộ. Các kiểm tra manifest, thời điểm công bố, số dòng và SHA-256 vẫn áp dụng. Có thể đặt `GOMO_FORECAST_WEBHDFS` thành địa chỉ WebHDFS của cùng cụm, hoặc truyền `--webhdfs ''` để dùng `hdfs dfs` cho các thao tác đọc.

Với `--timings`, JSON trả thêm `timings_s` cho thời gian nạp checkpoint, chuẩn bị Clean, chạy model và công bố. `before_model` đo từ khi M10 bắt đầu lượt đến lúc gọi model, gồm cả kiểm tra Forecast đã có. Các lượt dùng lại ORC trả `null` cho `before_model` và `inference`. Thời gian Oozie/YARN chờ cấp tác vụ trước khi khởi động M10 nằm ngoài phép đo này. [Đo hàng đợi và độ trễ trên GO-MO](../tests/runtime/m10_queue_20261209/README.md)

### Chạy nhiều cửa sổ cùng lúc

Truyền một `--ready` cho mỗi cửa sổ đã sẵn sàng. M10 bỏ marker trùng và dùng hàng đợi chung. Trên CPU, một cửa sổ dùng một bản model, hai cửa sổ nhận tối đa hai bản và từ ba cửa sổ dùng tối đa ba bản. Worker hoàn thành một lượt sẽ nhận cửa sổ kế tiếp. Dùng `--max-workers 2` để đặt giới hạn hai bản. Trên CUDA, giới hạn mặc định là một.

```bash
GOMO_FORECAST_PYTHON="$PWD/.venv-m10/bin/python" bash M10/run.sh run \
  --ready '/gomo/oozie/m07/runs/<workflow-1>/_CLEAN_READY' \
  --ready '/gomo/oozie/m07/runs/<workflow-2>/_CLEAN_READY' \
  --ready '/gomo/oozie/m07/runs/<workflow-3>/_CLEAN_READY' \
  --checkpoint model_du_bao/best_model.pt --timings
```

Mỗi worker chạy model cho toàn bộ cửa sổ được phân và giữ bản model đã nạp để xử lý các cửa sổ kế tiếp. M10 xử lý các yêu cầu đăng ký Hive lần lượt trong cùng một lệnh. JSON lô ghi `workers_started` và danh sách `results` có worker cùng `queue_wait_s` cho từng marker. Nếu một cửa sổ lỗi, M10 vẫn xử lý các cửa sổ khác, ghi lỗi theo marker và trả mã thoát khác 0. Hàng đợi nhận danh sách marker của lần gọi M10. Mỗi Shell Action M07 chỉ nhận một marker của chính workflow đó.

## Đầu ra

ORC Snappy được ghi ở `/gomo/forecast/forecast_id=<sha256>/data/predictions.orc` và đăng ký vào `gomo_forecast.traffic_predictions` theo phân vùng `forecast_id`.

| Cột | Ý nghĩa |
| --- | --- |
| `forecast_origin` | Mốc đo cuối được chọn để bắt đầu dự báo, theo giờ Madrid |
| `target_time` | Mốc tương lai theo giờ Madrid |
| `horizon_min` | Số phút từ mốc chốt đến mốc dự báo |
| `sensor_id` | ID cảm biến trong checkpoint |
| `pred_traffic_intensity` | Lưu lượng dự báo, xe/giờ |
| `pred_sensor_occupancy` | Độ chiếm dụng dự báo, phần trăm |

Checkpoint hiện có 4.439 cảm biến, tạo 53.268 dòng cho mỗi lượt. Bản công bố kèm `manifest.json` lưu nguồn Clean, checkpoint, độ phủ và checksum ORC. M10 ghi `_FORECAST_READY` sau khi xác minh ORC và vị trí phân vùng Hive. Chạy lại cùng nguồn và checkpoint dùng lại ORC đã ghi. Nếu Hive lỗi sau khi ghi ORC, lượt chạy tiếp theo hoàn tất đăng ký và marker.

M11 theo dõi `_FORECAST_READY` và công bố thống kê toàn mạng theo từng chân trời cùng chuỗi dự báo cho từng cảm biến. [Thống kê trực tiếp M11](../M11/README.md)

```bash
GOMO_FORECAST_PYTHON="$PWD/.venv-m10/bin/python" bash M10/run.sh verify-ready \
  --marker '/gomo/forecast/forecast_id=<sha256>/_FORECAST_READY'
```

## Kiểm thử cục bộ

```bash
python -B -m unittest -v M10.test_m10
```

Bộ kiểm thử chạy checkpoint thật trên CPU và đọc ghi ORC Snappy thật. HDFS và Beeline được mô phỏng để thử chọn phân vùng qua nửa đêm, loại phiên bản đến sau marker, che mốc thiếu, phát hiện tệp nguồn bị sửa và công bố lại sau lỗi Hive.

## GOMO-M10-01 · Nghiệm thu từ Clean đến Hive

Ca này dùng các marker `_CLEAN_READY` đã được M07 công bố. Trình kiểm thử gọi lệnh M10 trực tiếp tại điểm bàn giao sau Verify Clean, ghi Forecast vào một đường dẫn HDFS và cơ sở dữ liệu Hive riêng cho CLI nghiệm thu.

| Bước | Kết quả cần kiểm tra |
| --- | --- |
| Chọn giờ đích và ngữ cảnh | Manifest ghi đủ các phân vùng Clean bao phủ 12 mốc đầu vào. Mốc chốt khớp thời điểm đã chọn cho ca thử. |
| Chạy M10 và xác minh marker | Có `_FORECAST_READY` hợp lệ. Manifest khớp checksum ORC và bảng Hive. |
| Đọc lại qua Hive | Có 53.268 dòng, gồm 4.439 ID duy nhất tại mỗi mốc trong 12 mốc từ +15 đến +180 phút. Các dòng khớp mốc chốt, thời điểm dự báo và miền giá trị của hai chỉ số. |
| Chạy lại cùng đầu vào | Lượt sau báo `reused=true`, giữ cùng `forecast_id`, marker, manifest và checksum ORC. |

Từ thư mục gốc trên GO-MO, dùng cùng môi trường Python đã cài phụ thuộc của M10. Nếu ba giờ đã có trong catalog chung, chỉ cần truyền marker giờ đích. Có thể dùng `--history-ready` nhiều lần để lập catalog riêng của ca thử từ các marker lịch sử đã xác minh.

```bash
source M00/env.sh
.venv-m10/bin/python -B -m M10.check_cluster \
  --ready '/gomo/oozie/m07/runs/<workflow-id>/_CLEAN_READY' \
  --expected-origin '2022-01-01 03:45:00' \
  --evidence tests/runtime/m10_acceptance
```

Chọn marker khớp mốc chốt và một thư mục minh chứng mới. Kết quả gồm `acceptance.json`, manifest đã xác minh, số dòng theo từng mốc Hive, 12 dự báo của cảm biến 1001 và kết quả lần chạy lại.

Script tái lập của cụm GO-MO chọn dữ liệu Clean ngày 01/01/2022 và mốc chốt 03:45 giờ Madrid. Script dùng các marker thật đã có cho giờ 01, 02 và 03. [Lệnh tái lập ca thử](../tests/runtime/m10_forecast_20261209/run.sh)

**Kết quả trên GO-MO ngày 09/12/2026** — GOMO-M10-01 đạt. Hive đọc đủ 53.268 dòng trong vùng thử cho 4.439 cảm biến ở 12 mốc từ 04:00 đến 06:45 giờ Madrid. Lượt chạy lại dùng cùng `forecast_id`, marker và checksum ORC. Biên bản nghiệm thu (`tests/runtime/m10_forecast_20261209/cluster-pass/acceptance.json`) · Đối chiếu 12 mốc trên Hive (`tests/runtime/m10_forecast_20261209/cluster-pass/hive-by-horizon.tsv`)

**Nghiệm thu lại với checkpoint epoch 40.** M10 chạy bằng đường dẫn mặc định. Manifest khớp SHA-256 của checkpoint mới. Hive đọc đủ 53.268 dòng và lượt chạy lại dùng lại bản công bố đã xác minh. [Biên bản checkpoint mới](../tests/runtime/m10_checkpoint_20261209/retest/acceptance.json)
