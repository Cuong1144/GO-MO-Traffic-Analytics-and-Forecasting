# M10 · Dự báo giao thông GO-MO

[SparseGWN-STID](model.py) nhận 12 khung cách nhau 15 phút và dự báo 12 mốc tiếp theo cho 4.439 cảm biến. Mỗi lượt tạo **53.268 cặp dự báo** lưu lượng và độ chiếm dụng.

[Đánh giá M10 trên dữ liệu Madrid với 5 baseline, 12 mốc dự báo và phân tích lỗi](../benchmarks/m10/README.md)

## Hai nguồn đầu vào

- **V2** dùng [G05](../lambda2/p8/e2e/bus.py) ghép 12 khung W2 thành W3. G06 phục vụ kết quả và G07 lưu trữ.
- **Xử lý lô V1** dùng [inputs.py](inputs.py) đọc các giờ Clean đã xác minh. [inference.py](inference.py) áp dụng thứ tự ID của checkpoint.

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

Lệnh in một đối tượng JSON với `forecast_id`, `ready`, `origin`, `rows`, `sensors_with_history` và `reused`. Mã thoát khác 0 báo lượt chạy lỗi. Trong [workflow M07](../M07/workflow.xml) từ `v17-m10`, Shell Action `forecast-m10` gọi trực tiếp `M10.batch.run` sau `verify-clean`. M07 ghi `ready` thành `forecast_ready` trong `forecast.json` và dữ liệu của action. [Checkpoint và xử lý lỗi](../M07/README.md#checkpoint-và-xử-lý-lỗi)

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

## Kiểm thử cục bộ

```bash
python -B -m unittest -v M10.test_m10
```

Xem [kiểm thử từ CSV](../tests/m10_project/README.md) khi thay đổi cách đọc Clean hoặc công bố dự báo.
