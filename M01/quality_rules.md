# M01.8 · Quy tắc chất lượng và chia tập theo thời gian

[M01](README.md) giữ nguyên giá trị và cờ nguồn để truy vết. [M09](../M09/README.md) chỉ dùng quan sát đạt đủ điều kiện dưới đây. [Định nghĩa cờ GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO/blob/main/README.md#interpolation-flag-is_interpolated).

## Kiểm tra từng chỉ số

1. Chỉ nhận `read_error=N`. Ghi `source_low_quality` cho `E`, `source_error` cho `S`, `source_quality_unknown` khi trống và `invalid_read_error` cho mã khác.
2. Đọc `is_interpolated` theo ba bit từ trái sang phải ứng với lưu lượng, độ chiếm dụng và tốc độ. `0` tương đương `000`. Bit 1 loại riêng chỉ số đó khỏi đầu vào và nhãn gốc với lý do `gomo_interpolated`.

## Giá trị, khả năng đo và khoảng trống

| Điều kiện | Phân loại và hành động |
|---|---|
| Không có dòng tại mốc dự kiến | `absent_row`. Có thể xét khôi phục khi có bằng chứng đo, mốc nằm trong cửa sổ hoạt động được chấp nhận và đủ ngữ cảnh đã kiểm thử. |
| Dòng có ô trống hoặc giá trị âm | `missing_value`. Số âm mã hóa thiếu dữ liệu theo tài liệu nguồn. |
| Độ chiếm dụng lớn hơn 100 | `out_of_range`. Phạm vi vật lý là 0–100%. |
| Lưu lượng hoặc độ chiếm dụng bằng 0 | Quan sát hợp lệ khi thời gian và khóa hợp lệ, cờ là `N`, bit tương ứng bằng 0 và chỉ số thuộc khả năng đo. Tính vào số đo hợp lệ và giữ `observed_mask=1`. |
| Tốc độ dương | Là bằng chứng quan sát khi thời gian và khóa hợp lệ, cờ là `N` và bit tốc độ bằng 0. M01 áp dụng sàng lọc theo quy tắc này. |
| Tốc độ 0 khi khả năng đo đã có bằng chứng | `speed_zero_unresolved`. Giữ số 0 gốc. Khi lưu lượng hợp lệ bằng 0, tốc độ trung bình của xe qua điểm có thể không xác định. Giữ `observed_mask=0` và chờ xác minh quy ước nguồn trước khi dùng làm nhãn hoặc xét tự động điền. |
| Khả năng đo chưa rõ | `unknown` khi thiếu cả metadata hiệu lực và bằng chứng của tháng. Số 0 được thống kê riêng. Giữ `observed_mask=0`, mẫu số kỳ vọng để trống và loại khỏi tập ứng viên tự động điền. |
| Ngoài khả năng đo | `unsupported` chỉ khi metadata hiệu lực xác nhận cho cặp cảm biến–chỉ số. Số mốc kỳ vọng bằng 0, xuất NULL cho giá trị phân tích và loại khỏi khôi phục. Dừng tạo danh mục nếu metadata này mâu thuẫn với số đo gốc đủ điều kiện. |
| Trùng khóa `(sensor_id, entry_date)` | Giữ mọi dòng trong thống kê raw. Loại cả mốc khỏi quan sát gốc, kể cả khi hai dòng giống nhau. |

## Giờ đổi mùa tại Madrid

| Giờ địa phương `Europe/Madrid` | Quy tắc |
|---|---|
| Chủ nhật cuối tháng 3, 02:00, 02:15, 02:30, 02:45 | `spring_nonexistent`. Bốn nhãn giờ không tồn tại. Giữ mọi dòng raw xuất hiện và loại bốn nhãn khỏi lưới đánh giá. |
| Chủ nhật cuối tháng 10, 02:00, 02:15, 02:30, 02:45 | `autumn_ambiguous`. Bốn nhãn giờ có hai cách quy đổi sang UTC. CSV thiếu độ lệch UTC nên giữ raw, loại cả bốn nhãn khỏi lưới đánh giá và khôi phục. |
| Mốc thường | Đọc theo giờ Madrid với bước 15 phút. Nhãn giờ bị loại ngắt cửa sổ mô hình và chuỗi khoảng trống. Chuỗi khoảng trống của M01 cũng dừng tại biên tháng. |

## Huấn luyện, xác thực và kiểm thử

Các biên là 00:00 giờ Madrid. Ngày bắt đầu được tính, ngày kết thúc được loại. [Biên chia tập dùng khi tái lập](splits.json).

| Tập | Bắt đầu | Kết thúc, không bao gồm | Công việc |
|---|---|---|---|
| Huấn luyện | 01/01/2022 | 01/01/2024 | Chọn cảm biến, xác định khả năng đo đủ điều kiện, khớp scaler và huấn luyện. |
| Xác thực | 01/01/2024 | 01/07/2024 | Chọn siêu tham số và ngưỡng với danh sách cảm biến và scaler đã lập từ train. |
| Kiểm thử | 01/07/2024 | 01/01/2025 | Đánh giá cuối với cấu hình đã chốt. |

Mọi cửa sổ lịch sử dùng để huấn luyện hoặc đánh giá phải nằm hoàn toàn trong tập của nó. Thống kê tháng của tập xác thực và kiểm thử là thống kê hậu kiểm. Việc chọn cảm biến và khớp scaler sử dụng riêng train. Khi đánh giá bằng cách chủ động che mẫu, dùng quan sát gốc đủ điều kiện làm đáp án và tính lỗi trên đúng các ô bị che. Với lô suy luận, dùng bằng chứng và ngữ cảnh đã có tại thời điểm chốt lô.
