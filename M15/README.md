# M15 · Dự báo W3 toàn mạng

> G05 V2 nhận W2 và ghi dự báo vào topic riêng theo lượt. Các tên topic cố định bên dưới thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

[window.py](window.py) ghép 12 khung 15 phút theo thứ tự cảm biến của [M10](../M10/README.md). [worker.py](worker.py) giữ mô hình trong bộ nhớ và phát dự báo cho [G06 và G07](../M16/README.md).

## Quy tắc chốt và phục hồi

- G04 ghi `sensor_metadata_version` từ cấu hình `--metadata-version`. Mặc định ghim SHA-256 của metadata M03 đang dùng trên GO-MO, snapshot `sqoop_daa556f2647ede7977bd2b0c`. Khi thay danh mục, truyền phiên bản mới cho G04 và chọn tên luồng mới ở M13. G05 cách ly bản thiếu phiên bản, sai khóa, sai checksum, đổi độ phân giải hoặc đổi metadata trong cùng luồng vào `gomo.dlq`. Dữ liệu G04 cũ thiếu phiên bản cần phát lại từ nguồn với tên luồng mới.
- Chốt theo thứ tự khi đã nhận mọi ID checkpoint hoặc khi tiến độ nhỏ nhất của ba partition trong luồng đạt cuối khoảng cộng `--grace` giây (mặc định 60). `--live-clock` dùng thêm giờ UTC của máy cho `sensor_*` đang đo trực tiếp. Bỏ tùy chọn này khi phát lại. ID ngoài checkpoint chỉ tăng bộ đếm `outside`. Bản trùng trong khoảng lưu được bỏ qua. Bản xung đột hoặc đến sau chốt được cách ly.
- Ma trận float32 theo đúng trục ID checkpoint, hai kênh xe/giờ và % chiếm dụng. Mốc vắng trong cửa sổ giữ ô NaN. Khi toàn bộ 11 mốc trước đều vắng, G05 tích lũy lại. Không suy luận riêng tại một nhãn không có bản ghi. G05 từ chối cửa sổ có giờ Madrid mơ hồ hoặc không tồn tại ở cả lịch sử và đích.
- `--coverage 0.8` là ngưỡng thử nghiệm. Mẫu hợp lệ phải có cả hai chỉ số. Mẫu số bằng 12 × số ID checkpoint. Khi thiếu độ phủ hoặc trống toàn bộ, G05 lưu lý do trong `g05_run` và tiếp tục sang nhãn sau. M11 hiển thị quyết định mới nhất theo luồng.
- Phiên bản cửa sổ băm 12 phiên bản ma trận theo thứ tự, kể cả mốc trống. Mỗi ma trận gắn với luồng, metadata, nhãn UTC và các event ID. `clean_as_of` dùng thời điểm Kafka ghi bản đầu vào muộn nhất trong cửa sổ. G05 phát manifest v2 và 27 phần mặc định, khóa bằng `forecast_id`. Mỗi phần tối đa 2.000 dòng. G06 và G07 xác minh checksum, mã checkpoint, thứ tự ID và 12 chân trời.
- SQLite lưu dữ liệu trước khi commit offset, rồi lưu quyết định và hàng đợi gửi trong một giao dịch. Lỗi gửi giữ nguyên nội dung cho lần thử sau. Sự cố sau khi Kafka xác nhận có thể dẫn đến gửi lại cùng ID. M16 xử lý lặp theo ID và checksum. Không xóa SQLite hoặc đổi tệp khi giữ offset. Chưa hỗ trợ chia G05 giữa nhiều worker. Nhật ký quyết định tăng theo số lượt.

## Chạy trong WSL GO-MO

Từ gốc dự án trong PowerShell, chạy [M12](../M12/README.md), [M13](../M13/README.md) và [M14](../M14/README.md). Sau đó mở các terminal riêng. Chỉ khởi động những nhóm chưa chạy. Dùng lại đúng SQLite đã lưu trạng thái của mỗi nhóm.

~~~powershell
wsl -d GO-MO -u gomo -- bash M15/run.sh --db /var/lib/gomo/m16/dashboard.sqlite --live-clock
wsl -d GO-MO -u gomo -- bash M16/run.sh G06 --db /var/lib/gomo/m16/dashboard.sqlite
wsl -d GO-MO -u gomo -- bash M16/run.sh G07 --db /var/lib/gomo/m16/archive.sqlite
wsl -d GO-MO -u gomo -- bash M11/run.sh --read-only --db /var/lib/gomo/m16/dashboard.sqlite --port 8767
~~~

G05 dùng chung SQLite với M11 để [dashboard](http://127.0.0.1:8767/) và `/api/status` hiển thị `w3` ngay khi tích lũy. G06 công bố lượt hoàn chỉnh vào cùng tệp. G07 dùng tệp khác. Cần PyTorch CPU của M00, PyArrow của M07.14 và thư viện Kafka của M12. Mặc định dùng `model_du_bao/best_model.pt`. Nếu đổi checkpoint bằng `--checkpoint`, dùng cùng checkpoint ở ba nhóm và tách trạng thái/offset của lần thử mới.

## Chốt lượt phát lại trên V1

G05 nạp lịch sử qua Kafka. Nhóm mới đọc từ offset sớm nhất còn lưu. Khi khởi động lại, G05 dùng 11 ma trận gần nhất và các bản ghi chưa chốt trong SQLite. Dùng ID checkpoint trong M13. Cần 12 mốc 15 phút cho lượt đầu, tương ứng 180 phút nếu phát từ nguồn phút đủ dữ liệu.

Đợi G04 phát xong rồi báo mốc **kết thúc loại trừ** cho G05. Ví dụ, nhãn cuối 10:00 Madrid có biên phải 10:15. Khi chạy lệnh này, dừng G05 thường trực trước.

~~~powershell
wsl -d GO-MO -u gomo -- bash M15/run.sh --db /var/lib/gomo/m16/dashboard.sqlite --once --stream history_demo --through 2022-01-01T10:15
~~~

`--once` đọc đến các offset cuối ghi nhận trên đủ ba partition. `--through` cho phép chốt sớm những khoảng đã kết thúc của đúng luồng này, kể cả khi có partition không gửi dữ liệu. Lệnh vẫn xử lý các luồng khác theo tiến độ riêng. Nếu chưa kết thúc dữ liệu, bỏ cặp tùy chọn này.

[Kiểm tra phục hồi và đối chiếu dự báo](../tests/check_m15.py)
