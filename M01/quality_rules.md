# M01.8 · Quy tắc chất lượng và chia tập theo thời gian

Giữ các giá trị và cờ nguyên bản để truy vết. Các quy tắc dưới đây xác định mẫu quan sát hợp lệ, danh mục khả năng đo và phạm vi xét khôi phục cho M09. [Định nghĩa cờ GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO/blob/main/README.md#interpolation-flag-is_interpolated).

## Cờ chất lượng và nội suy

| Điều kiện | Phân loại ở M01 và cách dùng ở M09 |
|---|---|
| `read_error=N` | Qua kiểm tra chất lượng nguồn. Kiểm tra tiếp giá trị, bit chỉ số, thời gian và khả năng đo. |
| `read_error=E` | Chất lượng thấp. Loại khỏi quan sát gốc, lưu lý do `source_low_quality`. |
| `read_error=S` | Nguồn báo có mẫu lỗi bị loại khỏi tổng hợp. Loại khỏi quan sát gốc, lưu `source_error`. |
| `read_error` trống | Chất lượng chưa rõ. Loại khỏi quan sát gốc, lưu `source_quality_unknown`. |
| `read_error` khác `N/E/S` | Cờ ngoài đặc tả, loại khỏi quan sát gốc và lưu `invalid_read_error`. |
| `is_interpolated=0` hoặc `000` | Cả ba bit bằng 0. Các chỉ số tiếp tục qua kiểm tra riêng. |
| Vị trí thứ nhất của `is_interpolated` | Bit bên trái ứng với `traffic_intensity`. Ví dụ `100` chỉ che lưu lượng. |
| Vị trí thứ hai của `is_interpolated` | Bit ở giữa ứng với `sensor_occupancy`. Ví dụ `010` chỉ che độ chiếm dụng. |
| Vị trí thứ ba của `is_interpolated` | Bit bên phải ứng với `avg_speed`. Ví dụ `001` chỉ che tốc độ. |
| Bit của chỉ số bằng 1 | Giữ giá trị nguồn và lý do `gomo_interpolated`. Loại khỏi quan sát gốc, nhãn và đầu vào của thử nghiệm khôi phục đầu tiên. |
| Cờ nội suy trống hoặc sai định dạng | Mã hợp lệ gồm `0` hoặc đúng ba ký tự `0/1`. Mã khác làm cả ba chỉ số thiếu xác nhận nguồn gốc, lưu `invalid_interpolation_flag`. |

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

Lý do ở bảng này là hợp đồng phân loại cho M09. Hồ sơ M01 tổng hợp theo tháng, đếm riêng mốc không có dòng và mốc có dòng nhưng thiếu quan sát gốc hợp lệ. Trạng thái `supported` từ quan sát có phạm vi trong tháng. Cửa sổ kỳ vọng suy ra từ mốc hợp lệ đầu tiên tới mốc hợp lệ cuối cùng của cặp cảm biến–chỉ số. Khoảng trống trong cửa sổ là tín hiệu cần kiểm tra cùng lịch hoạt động khi có. [Tài liệu CSV lịch sử của Madrid, trang 4–5](https://datos.madrid.es/ru/dataset/208627-0-transporte-ptomedida-historico/resource/208627-81-transporte-ptomedida-historico/download/208627-81-transporte-ptomedida-historico.pdf#page=4).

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
