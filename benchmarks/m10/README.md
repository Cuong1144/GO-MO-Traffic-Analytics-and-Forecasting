# M10 · Chất lượng dự báo giao thông Madrid

**M10 có MAE thấp nhất ở cả 12 mốc cho cả hai chỉ số** khi so với 5 baseline thống kê trên dữ liệu tháng 3–4/2024. So với từng baseline có MAE toàn kỳ thấp nhất, M10 giảm **36,21%** sai số lưu lượng so với FourWeeks và **18,71%** sai số độ chiếm dụng so với HistoricalAverage.

![MAE M10 và baseline tốt nhất theo từng mốc](horizons.png)

## Kết quả toàn kỳ

Lưu lượng tính bằng xe/giờ, độ chiếm dụng tính bằng điểm phần trăm. Trong mỗi cột, hai số lần lượt là **lưu lượng / độ chiếm dụng**. WMAPE tính bằng % cho cả hai.

| Phương pháp | MAE | RMSE | WMAPE (%) | Bias |
|---|---:|---:|---:|---:|
| Persistence | 119,36 / 3,12 | 273,15 / 7,01 | 31,65 / 57,19 | +0,15 / +0,001 |
| Daily | 93,19 / 2,87 | 237,22 / 6,75 | 24,71 / 52,47 | −0,03 / +0,04 |
| Weekly | 82,24 / 2,82 | 232,08 / 7,09 | 21,81 / 51,54 | −2,01 / +0,10 |
| FourWeeks | 70,78 / 2,45 | 191,93 / 5,81 | 18,77 / 44,88 | −4,99 / +0,08 |
| HistoricalAverage | 72,22 / 2,33 | 186,60 / 5,55 | 19,15 / 42,61 | −15,55 / −0,28 |
| **M10** | **45,15 / 1,89** | **110,65 / 4,55** | **11,97 / 34,64** | +1,78 / −0,19 |

[CSV toàn kỳ](overall.csv) · [Độ phủ và mã SHA-256 của checkpoint](coverage.json)

Mỗi cặp dự báo và nhãn hợp lệ có trọng số như nhau. Với sai số e = dự báo − thực tế, MAE là trung bình |e|, RMSE là căn trung bình e², bias là trung bình e. WMAPE = 100 × tổng |e| / tổng |thực tế|. Bias gần 0 vẫn có thể đi kèm MAE lớn khi các sai số trái dấu bù nhau.

## Sai số theo thời gian và cảm biến

[12 mốc dự báo](horizons.csv) · [Nhóm thời gian và loại đường](segments.csv) · [Từng cảm biến](sensors.csv) · [Giá trị cực đoan](extremes.csv)

Từ +15 đến +180 phút, MAE tăng 11,56 xe/giờ và khoảng 0,24 điểm phần trăm. Ở +15 phút, giữ nguyên số đo gần nhất là phương án tham chiếu mạnh nhất. Từ +45 phút, trung bình bốn tuần tốt nhất cho lưu lượng trong nhóm baseline.

- **Loại đường và ngày.** M30 có MAE lưu lượng 126,66 so với 36,34 của URB, nhưng WMAPE tương ứng là 9,29% và 12,67%. M10 dẫn đầu về MAE lưu lượng trong 59/61 ngày. Ngày 11/03, FourWeeks đạt 43,91 so với 46,30 của M10. Ngày 26/03, Daily đạt 49,09 so với 50,01. M10 dẫn đầu độ chiếm dụng cả 61 ngày.
- **Cảm biến.** M10 tốt hơn FourWeeks về lưu lượng tại 4.219/4.392 cảm biến và tốt hơn HistoricalAverage về độ chiếm dụng tại 3.982/4.392 cảm biến. Trung vị và phân vị 95 của MAE theo cảm biến là 31,33 và 136,32 xe/giờ, 1,24 và 6,13 điểm phần trăm. Ưu tiên kiểm tra 3716 (MAE lưu lượng 718,70), 6070 (bias −458,45 xe/giờ) và 5504 (bias +28,56 điểm phần trăm). Đọc cùng số mẫu vì cảm biến 10202 chỉ có 24 lượt dự báo được chấm. [Chi tiết từng cảm biến](sensors.csv)
- **Lưu lượng cực đoan.** Chỉ 137 ô cảm biến–thời gian có nhãn từ 10.000 xe/giờ trở lên. Chúng xuất hiện trong 1.644 lượt dự báo, chiếm 14,07% tổng bình phương sai số lưu lượng. Lúc 16:45 ngày 10/03, cảm biến 5423 ghi 69.961 xe/giờ với cờ hợp lệ, trong khi dự báo từ 16:00 là 1.180,08. Giữ nguyên nhãn này trong kết quả chính. Cần xác minh nguồn trước khi kết luận lỗi thiết bị. [Lỗi tuyệt đối lớn nhất từng mốc](extremes.csv)
- **Độ chiếm dụng cao.** Với nhãn từ 90% trở lên, MAE tới 47,88 điểm phần trăm, bias −47,81. Mô hình thường dự báo thấp trong nhóm này. Phân nhóm theo giá trị thực chỉ hỗ trợ chẩn đoán sau dự báo. [Sai số theo mức thực tế](levels.csv)

## Phương pháp và giới hạn

1. **Dữ liệu.** Theo `model_du_bao/GOMO_Colab_All_In_One.ipynb`, giai đoạn huấn luyện là 2022–2023, validation tháng 1–2/2024, test từ 01/03 đến hết 30/04/2024. Nạp `model_du_bao/best_model.pt`, xác minh SHA-256 và thứ tự 4.439 cảm biến, không huấn luyện lại. Lưới giờ địa phương đều 96 ô/ngày theo notebook, không hiệu chỉnh riêng ngày chuyển giờ mùa hè.
2. **Cửa sổ.** Dùng 12 bước quá khứ để dự báo 12 bước tiếp theo, trượt 15 phút. Thời điểm phát dự báo đầu tiên là 23:45 ngày 29/02, cuối cùng là 20:45 ngày 30/04. Cả 5.845 cửa sổ đều có đủ 12 thời điểm đích trong tập test. Các cửa sổ chồng lấn nên số lượt chấm lớn hơn số nhãn riêng biệt.
3. **Đầu vào.** Giữ cặp số hữu hạn, giới hạn lưu lượng từ 0 và độ chiếm dụng trong [0,100]. Giữ mặt nạ quan sát, điền thiếu bằng giá trị trước đó, khởi tạo bằng lịch sử trước 2024 hoặc trung bình checkpoint. Đầu vào có thể chứa điểm bị gắn cờ hoặc đã nội suy ở nguồn theo quy trình notebook. Chưa xác minh nguồn nội suy có chỉ dùng quá khứ hay không.
4. **Nhãn chung.** Chỉ chấm cặp hữu hạn có `read_error=N`. Chuẩn hóa `is_interpolated` thành ba chữ số, coi thiếu cờ là 000, yêu cầu chữ số đầu bằng 0 cho lưu lượng và chữ số thứ hai bằng 0 cho độ chiếm dụng. Trong 25.994.784 ô, có 24.786.460 nhãn lưu lượng và 24.748.522 nhãn độ chiếm dụng hợp lệ. Mỗi chỉ số có 4.392 cảm biến được chấm, tương ứng 296.875.081 và 296.420.907 lượt dự báo mỗi phương pháp.
5. **Đối chứng.** Persistence giữ giá trị cuối cửa sổ. Daily và Weekly lấy cùng giờ đích trước 1 ngày và 7 ngày. FourWeeks lấy trung bình cùng giờ đích trước 7, 14, 21 và 28 ngày. HistoricalAverage chỉ học trên nhãn sạch 2022–2023 theo cảm biến, thứ, khung 15 phút và chỉ số. 28.490 ô lịch sử trống dùng trung bình checkpoint.
6. **Kiểm tra suy luận.** Chạy BF16, batch 4 trên RTX 3050 Ti Laptop, PyTorch 2.7.1+cu118. Đầu ra mỗi batch đầy đủ có dạng 4 × 12 × 4.439 × 2. MAE toàn kỳ khớp notebook ở hai chữ số thập phân. [Đối chiếu 61 cửa sổ](probe.csv) lấy một cửa sổ mỗi ngày. `Predictor.predict_at` FP32 đạt MAE 44,2444 / 1,8563 so với 44,2305 / 1,8567 của BF16 trên cùng mẫu. Hai cách cũng khác xử lý đầu vào thiếu, nên chưa thể quy chênh lệch cho riêng độ chính xác số. Phép thử này không đo đường chạy trực tiếp của V2.

## Tái lập từ thư mục gốc

Cần Python với môi trường M10, NumPy, PyArrow, PyTorch CUDA hỗ trợ BF16, tzdata và Matplotlib. Dùng các tệp `data/traffic_data_2022.csv`, `data/traffic_data_2023.csv`, `data/traffic_data_2024.csv`, `data/traffic_sensors.csv` và checkpoint cục bộ. Dành khoảng 4 GiB trống cho bộ nhớ đệm `tests/runtime/m10_p0`. Chạy tuần tự, không dùng chung bộ nhớ đệm giữa hai lần chạy. Bước chuẩn bị vô hiệu hóa kết quả tạm cũ, các bước đánh giá ghi lại CSV tại đây.

```powershell
$env:OMP_NUM_THREADS='2'
$env:OPENBLAS_NUM_THREADS='1'
$env:MKL_NUM_THREADS='2'
python -B benchmarks/m10/prepare.py
python -B benchmarks/m10/infer.py --smoke
python -B benchmarks/m10/infer.py
python -B benchmarks/m10/evaluate.py
python -B benchmarks/m10/diagnose.py
python -B benchmarks/m10/probe.py
python -B benchmarks/m10/plot.py
python -B benchmarks/m10/test_eval.py
```

Để kiểm tra nhanh công thức, thời gian, mặt nạ, độ phủ và các bảng đã lưu, chỉ chạy lệnh cuối. Không cần khởi động dịch vụ V2 hoặc gửi dữ liệu vào Kafka.
