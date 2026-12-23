# P8 · Nghiệm thu rút gọn trên GO-MO-P0 ngày 20/12/2026

## Bổ sung ngày 21/12/2026 · Lịch sử và chuyển tải

**Đạt diễn tập rút gọn trên bản sao. Giữ V1.** [Biên nhận tổng hợp](../../../tests/runtime/lambda2_a18/p8-history-audit.json) và [12 mốc đọc từ Chrome](../../../tests/runtime/lambda2_a18/p8-history-ui.json).

1. Dùng bản trích P7 ngày 09/01/2022 từ traffic_data_2022.csv đã kiểm tra SHA-256. Khoảng 10–13 giờ Madrid gồm 53.016 số đo theo quý giờ. M13 phát vào Kafka riêng. G02 làm sạch, W2 giữ bước 15 phút. Có 324 bản ghi ngoài trục mô hình và 576 vị trí thiếu. Không nhân thành số đo từng phút. Độ phủ đầu vào mô hình 93,71%. G05 dự báo 53.268 điểm. Hai nhánh G06 và G07 khớp. Đã đọc lại ORC từ HDFS, so từng giá trị Hive và kiểm tra marker sau công bố. Chrome bật tùy chọn xem mốc đã qua và đối chiếu đủ 12 mốc cảm biến 1001 với API.
2. Cổng 28883 nhận hai luồng đọc đồng thời. Đổi từ M11 đóng băng trên bản sao SQLite (28884) sang MySQL V2 lịch sử (28885), đọc bộ dữ liệu khác trên 28880, trở về 28885 rồi quay lui 28884. Kiểm tra mã phiên, máy chủ, chuỗi điểm dự báo và số liệu toàn mạng. 224 lượt đạt, p95 27,00 ms, cao nhất 34,22 ms. Chỉ đổi đích của cổng diễn tập. Không đo chi phí dựng MySQL trong số liệu này.
3. Sau thử, các cổng tạm đã đóng. Hàng đợi và phiên e2e9636 trên 28880 giữ nguyên. 65/65 kiểm thử P8 Linux đạt. Tệp dự báo thử lưu tại /var/lib/gomo-p8/history-p8. Hive dùng riêng gomo_p8history_f32b0792a1e270e8.traffic_predictions.

Kiểm tra lại từ gốc dự án bằng `python -B -m lambda2.p8.resident.history_review`. Bằng chứng trong tests/runtime/lambda2_a18/p8-history-*. Bài thử dùng dữ liệu lịch sử và chuyển đường đọc. Nguồn thực một phút, chuyển quyền ghi, theo dõi sau chuyển và ngừng hệ thống gốc vẫn ngoài phạm vi. Không thay đổi cấu hình của pipeline chính.

1. Kiểm thử hồi quy đạt 121/121. Kiểm tra lại e2e2 trả về PASS HOLD. GO-MO gốc đang tắt khi triển khai. Không thử cạnh tranh cổng giữa hai distro.
2. Gửi lại acceptance01 khi đang chạy chỉ tạo một yêu cầu. Sau SIGTERM ở worker, systemd thay PID 2906 bằng 4118. Lần hai dùng e2e9636 riêng, giữ e2e1477 dở để điều tra. Thử dừng tiến trình API cũng phục hồi được Dashboard e2e2 với PID mới 5348 trong khi xử lý.
3. M13 mô phỏng ba giờ với 799.020 bản ghi. M17 đo 711,119 giây với 131 mẫu, khoảng cách lớn nhất 8,957 giây. Tồn đọng nhóm cao nhất 1.589.020, cuối đợt 0. G03 đủ 180 cửa sổ, G04 và G05 mỗi nhóm 12. M07 đã chạy, công bố và xác minh. Nhật ký Kafka báo mất kết nối khi đóng broker tạm cuối đợt. Các bước closed, 12-verify và sealed đều đạt.
4. Hàng đợi chuyển done và worker về idle. Timer dựng lại MySQL để đổi phiên. Cổng 28880 tạm từ chối kết nối trong lúc dựng bảng. Lúc 20h56 Windows đọc được sim_e2e9636_00d6de0d với 180 phút, 53.268 điểm dự báo và chênh lệch ba giờ đều bằng 0. Cả ba đơn vị systemd đều active.

Bằng chứng Windows ở `tests/runtime/lambda2_a18/p8-resident-*`. Nhật ký và biên nhận từng bước ở `/opt/gomo-p8/tests/runtime/lambda2_a18/e2e9636` trên bản sao.

Giữ V1. Chưa thử khởi động nguội, nguồn ngoài liên tục, chuyển tải thật hoặc quay lui trên hệ thống chính. [Hướng dẫn vận hành](README.md).

## Bước 1–4 ngày 20/12/2026

- 65/65 kiểm thử Linux đạt. Tệp tổng hợp hai phút qua M13 và Kafka KRaft riêng đạt 8.878 ACK. Ba phân vùng có 2.852, 2.972 và 3.054 bản ghi. Hai lượt quét tạo một yêu cầu trong hàng đợi thử. Chưa nghiệm thu nguồn thực 180 phút xuyên suốt tới Dashboard.
- Đổi phiên 28881 sang 28882 trên cùng e2e9636 trong 38,28 giây. 83 lần đọc API đều đạt, lâu nhất 10,31 ms. Chưa đo khi đổi sang bộ dữ liệu khác.
- Đã tạo Startup cho tài khoản hiện tại và chạy chính lệnh đăng nhập khi GO-MO-P0 đã tắt. GO-MO gốc vẫn tắt. Dịch vụ phục vụ từ 21h16m21 đến 21h17m14 mất 53 giây để công bố. Trong giai đoạn này có HTTP 503. Sau đó 4 đơn vị active, không có yêu cầu lỗi, 180 phút, 53.268 điểm, ba giờ khớp. Chỉ khởi động lại distro, chưa reboot Windows.
- Bằng chứng trong tests/runtime/lambda2_a18 gồm p8-steps-linux.log, p8-feed.log, p8-switch.json và p8-cold-start.json. Bước tiếp theo là khởi động lại Windows, đăng nhập cùng tài khoản rồi kiểm tra Dashboard mà không gọi start thủ công.

## Bước 5 và đối chiếu bước 6 ngày 20/12/2026

Windows khởi động lúc 22h15m59 giờ Việt Nam. Dịch vụ bắt đầu lúc 22h16m59 và công bố e2e9636 lúc 22h17m55. Trước khi chạy lệnh trong WSL, Windows đã thấy GO-MO-P0 đang chạy, GO-MO đang tắt và API trả về đúng phiên. Không gọi start. Cả bốn đơn vị active, ba dịch vụ có NRestarts bằng 0.

Dashboard trả HTTP 200 từ Windows. Hàng đợi và mã dự báo giữ nguyên, đủ 180 phút và 53.268 điểm, ba chênh lệch bằng 0. Kiểm lại bằng chứng đợt trước cho thấy M07 hoàn tất bốn tác vụ, không trùng và M17 có 131 mẫu, 24 vị trí, tồn cuối bằng 0. Worker rảnh nên chưa phát sinh đợt M07/M17 mới. Đạt phục hồi sau đăng nhập. Chưa nghiệm thu thay V1.

Bằng chứng nằm trong tests/runtime/lambda2_a18/p8-reboot*. Để đối chiếu lại khi chưa chạy thêm đợt mới, dùng `wsl.exe -d GO-MO-P0 -u root -- python3 -B -m lambda2.p8.resident.check_reboot tests/runtime/lambda2_a18/p8-cold-start.json` sau khi xác nhận distro đang chạy.
