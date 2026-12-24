# M15 · Dự báo W3 toàn mạng

> G05 V2 nhận W2 và ghi dự báo vào topic riêng theo lượt. Các tên topic cố định bên dưới thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

G05 (`gomo-inference`) đọc cả ba partition của `gomo.traffic.15m`. Một tiến trình giữ một [Predictor M10](../M10/inference.py) trong bộ nhớ và gửi dự báo tới `gomo.forecast`. [G06 và G07](../M16/README.md) nhận hai bản độc lập.

## Chạy trong WSL GO-MO

Từ gốc dự án trong PowerShell, chạy [M12](../M12/README.md), [M13](../M13/README.md) và [M14](../M14/README.md). Sau đó mở các terminal riêng. Chỉ khởi động những nhóm chưa chạy. Dùng lại đúng SQLite đã lưu trạng thái của mỗi nhóm.

~~~powershell
wsl -d GO-MO -u gomo -- bash M15/run.sh --db /var/lib/gomo/m16/dashboard.sqlite --live-clock
wsl -d GO-MO -u gomo -- bash M16/run.sh G06 --db /var/lib/gomo/m16/dashboard.sqlite
wsl -d GO-MO -u gomo -- bash M16/run.sh G07 --db /var/lib/gomo/m16/archive.sqlite
wsl -d GO-MO -u gomo -- bash M11/run.sh --read-only --db /var/lib/gomo/m16/dashboard.sqlite --port 8767
~~~

G05 dùng chung SQLite với M11 để [dashboard](http://127.0.0.1:8767/) và `/api/status` hiển thị `w3` ngay khi tích lũy. G06 công bố lượt hoàn chỉnh vào cùng tệp. G07 dùng tệp khác. Cần PyTorch CPU của M00, PyArrow của M07.14 và thư viện Kafka của M12. Mặc định dùng `model_du_bao/best_model.pt`. Nếu đổi checkpoint bằng `--checkpoint`, dùng cùng checkpoint ở ba nhóm và tách trạng thái/offset của lần thử mới.

### Phát lại

G05 nạp lịch sử qua Kafka. Nhóm mới đọc từ offset sớm nhất còn lưu. Khi khởi động lại, G05 dùng 11 ma trận gần nhất và các bản ghi chưa chốt trong SQLite. Dùng ID checkpoint trong M13. Cần 12 mốc 15 phút cho lượt đầu, tương ứng 180 phút nếu phát từ nguồn phút đủ dữ liệu.

Đợi G04 phát xong rồi báo mốc **kết thúc loại trừ** cho G05. Ví dụ, nhãn cuối 10:00 Madrid có biên phải 10:15. Khi chạy lệnh này, dừng G05 thường trực trước.

~~~powershell
wsl -d GO-MO -u gomo -- bash M15/run.sh --db /var/lib/gomo/m16/dashboard.sqlite --once --stream history_demo --through 2022-01-01T10:15
~~~

`--once` đọc đến các offset cuối ghi nhận trên đủ ba partition. `--through` cho phép chốt sớm những khoảng đã kết thúc của đúng luồng này, kể cả khi có partition không gửi dữ liệu. Lệnh vẫn xử lý các luồng khác theo tiến độ riêng. Nếu chưa kết thúc dữ liệu, bỏ cặp tùy chọn này.

## Quy tắc chốt và phục hồi

- G04 ghi `sensor_metadata_version` từ cấu hình `--metadata-version`. Mặc định ghim SHA-256 của metadata M03 đang dùng trên GO-MO, snapshot `sqoop_daa556f2647ede7977bd2b0c`. Khi thay danh mục, truyền phiên bản mới cho G04 và chọn tên luồng mới ở M13. G05 cách ly bản thiếu phiên bản, sai khóa, sai checksum, đổi độ phân giải hoặc đổi metadata trong cùng luồng vào `gomo.dlq`. Dữ liệu G04 cũ thiếu phiên bản cần phát lại từ nguồn với tên luồng mới.
- Chốt theo thứ tự khi đã nhận mọi ID checkpoint hoặc khi tiến độ nhỏ nhất của ba partition trong luồng đạt cuối khoảng cộng `--grace` giây (mặc định 60). `--live-clock` dùng thêm giờ UTC của máy cho `sensor_*` đang đo trực tiếp. Bỏ tùy chọn này khi phát lại. ID ngoài checkpoint chỉ tăng bộ đếm `outside`. Bản trùng trong khoảng lưu được bỏ qua. Bản xung đột hoặc đến sau chốt được cách ly.
- Ma trận float32 theo đúng trục ID checkpoint, hai kênh xe/giờ và % chiếm dụng. Mốc vắng trong cửa sổ giữ ô NaN. Khi toàn bộ 11 mốc trước đều vắng, G05 tích lũy lại. Không suy luận riêng tại một nhãn không có bản ghi. G05 từ chối cửa sổ có giờ Madrid mơ hồ hoặc không tồn tại ở cả lịch sử và đích.
- `--coverage 0.8` là ngưỡng thử nghiệm. Mẫu hợp lệ phải có cả hai chỉ số. Mẫu số bằng 12 × số ID checkpoint. Khi thiếu độ phủ hoặc trống toàn bộ, G05 lưu lý do trong `g05_run` và tiếp tục sang nhãn sau. M11 hiển thị quyết định mới nhất theo luồng.
- Phiên bản cửa sổ băm 12 phiên bản ma trận theo thứ tự, kể cả mốc trống. Mỗi ma trận gắn với luồng, metadata, nhãn UTC và các event ID. `clean_as_of` dùng thời điểm Kafka ghi bản đầu vào muộn nhất trong cửa sổ. G05 phát manifest v2 và 27 phần mặc định, khóa bằng `forecast_id`. Mỗi phần tối đa 2.000 dòng. G06 và G07 xác minh checksum, mã checkpoint, thứ tự ID và 12 chân trời.
- SQLite lưu dữ liệu trước khi commit offset, rồi lưu quyết định và hàng đợi gửi trong một giao dịch. Lỗi gửi giữ nguyên nội dung cho lần thử sau. Sự cố sau khi Kafka xác nhận có thể dẫn đến gửi lại cùng ID. M16 xử lý lặp theo ID và checksum. Không xóa SQLite hoặc đổi tệp khi giữ offset. Chưa hỗ trợ chia G05 giữa nhiều worker. Nhật ký quyết định tăng theo số lượt.

## Kiểm thử

Ngày 12/12/2026, G05 nhận 57.707 bản ghi, khởi động lại ở 11/12, tạo hai lượt có độ phủ 98,92%. G06 trả đủ 53.268 dòng mỗi lượt, sai lệch lớn nhất so với M10 trên cùng đầu vào bằng 0. G07 công bố hai marker và đọc lại được cả hai bảng ORC. Truy vấn Hive lượt thứ hai kiểm tra đủ 4.439 ID tại mỗi chân trời.

Kết quả G05–G07 (`tests/runtime/m15/m15_a53465aaf41e/acceptance.json`) · Hive theo chân trời (`tests/runtime/m15/m15_a53465aaf41e/hive-by-horizon.tsv`) · Kiểm thử tự động (`tests/runtime/m15/unit.log`)

[Kiểm thử cục bộ](../tests/test_m15.py) kiểm tra tiến độ các partition, kết thúc phát lại, độ phủ, DST Madrid, mất mốc, gửi lại và hai cửa sổ chung 11 mốc. [Kiểm thử tích hợp](../tests/check_m15.py) đọc ba marker Clean đã xác minh, tạo bản ghi theo định dạng G04, dùng topic và nhóm Kafka tạm, HDFS và database Hive riêng. Phép thử này bắt đầu ở đầu ra W2. Mốc 04:00 sao chép 03:45 để thử bước dịch thứ hai.

~~~bash
source M00/env.sh
export PYTHONPATH=.:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages
/opt/gomo/recovery/current/bin/python -B -m unittest tests.test_m15
/opt/gomo/recovery/current/bin/python -B -m tests.check_m15
~~~
