# LAB Lambda 2.0

[V2](../../V2_CA_NHAN.md) dùng `GO-MO-R1-LAB` để chạy dịch vụ. Thư mục này chứa công cụ tạo tải, đọc nhật ký và kiểm tra kết quả.

## Kiểm tra ngoại tuyến

Từ thư mục gốc, dùng Python 3.10+. Lệnh đầu chỉ cần bản clone. Lệnh thứ hai cần đủ năm thư mục lượt chạy trong `tests/runtime/lab/`.

```powershell
python -B -m unittest discover -s tests/cleanlab -p test_benchmark_v2.py
python -B tests/cleanlab/benchmark_v2.py
```

## Lần theo một lượt

1. [replay.py](replay.py) xử lý lượt phát lại trong LAB.
2. [audit.py](audit.py) đối chiếu offset Kafka, biên nhận và kết quả từng lượt.
3. [benchmark_v2.py](benchmark_v2.py) tổng hợp các lượt hoàn tất. Đối chiếu [nghiệm thu LAB](NGHIEM_THU.md) trước khi so sánh với [báo cáo](../../benchmarks/README.md).

[send.py](send.py) và [offsets.py](offsets.py) thuộc quy trình cũ phụ thuộc P0 đã gỡ. Giữ nguyên `tests/runtime/v2-official/` khi dọn nhật ký.
