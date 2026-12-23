# P3 · Xử lý phút và hợp đồng W2

[Biên bản P3](NGHIEM_THU.md) · [Bản sao P0](../README.md) · [Kho tham chiếu P2](../p2/README.md)

GO-MO-P0 là distro WSL2 đăng ký từ ảnh đĩa phục hồi tại `tests/runtime/lambda2_a18/clone/ext4.vhdx`. Distro GO-MO dùng `M00/runtime/wsl/ext4.vhdx`. Hai ổ lưu riêng nhưng cùng máy, chia sẻ CPU, RAM, dung lượng vật lý và các cổng hạ tầng. V1 phục hồi chạy bằng mã đóng băng ở `tests/runtime/lambda2_a18/v1`. P3 chạy có giới hạn theo từng đợt trong bản sao. Không dùng script này khi GO-MO gốc đang chạy.

## Các đường dữ liệu

- `archive.py` kiểm chứng nguồn Raw P2 bằng SHA-256 và offset từng phân vùng. `transport.py` dùng M13 Raw v1 và G02 đóng băng, nhóm và topic riêng dưới `gomo.v2.<đợt>.`. Một worker giữ cả ba phân vùng. Chỉ phát vào topic của đợt thử. Worker G02 lưu dữ liệu, offset và hàng đợi trước khi commit Kafka.
- `ring.py` và `engine.py` giữ 60 phút UTC, tổng ngày Madrid và thống kê 5/15/30/60 phút cho mỗi ID và toàn mạng. Mẫu vắng có số nhận 0. Trung bình có số hợp lệ 0 trả về NULL. G03 ghi vòng đệm, offset và hàng đợi vào cùng giao dịch SQLite. Mỗi lô W1 gồm tiêu đề JSON và các mảng số nén. Dùng `ring.unpack` hoặc `ring.stats` để đọc.
- `sink.py` ghi các phần tối đa 32 KiB vào MySQL `gomo_p3.p3_part`, đọc lại rồi tạo bản ghi công bố duy nhất theo đợt, luồng, phút. View `p3_w1` chỉ trả các phần của phiên đã công bố. Dùng quyền đọc và nhập riêng của P2. Không thay con trỏ P2.
- `contract.py` đóng gói W2 schema 2 theo khóa luồng, cảm biến và mốc UTC đầu 15 phút. Bản ghi giữ đơn vị, thời lượng, cờ nguồn, lý do loại, số nhận, số hợp lệ, tổng trước làm tròn, độ phủ, giá trị mô hình, phiên bản metadata và mã băm. Đầu vào 15 phút đi qua một lần. G05 nhận hình chiếu schema 1 đã băm lại, G08 nhận đủ schema 2. `stream.py` chỉ phát W2 sau khi mẫu thử đạt.
- `policy.py` có các cờ riêng cho mốc tiến độ theo phân vùng, thời gian im lặng, hạn trực tiếp, khoảng chờ, độ phủ và cửa sổ thiếu. Dùng `switch` tại biên W2 đã chốt. Mốc kết thúc replay loại trừ phút cuối biên. M17 ghi phiên hiệu chỉnh W1/W2 riêng theo phiên cha, không ghi đè bản đã công bố. Đây là tính lại cửa sổ bị muộn trong vùng thử, chưa lan truyền sang các bản công bố về sau.

## Tái kiểm thử

Yêu cầu bản sao có đủ P0–P2 của đợt lambda2_a18, wheel PyMySQL đã xác minh, Kafka còn dữ liệu, G01 V1 đã cấu hình và không có chế độ P1 đang mở. Kiểm tra `wsl.exe -l -v`, cổng trống và đường dẫn ổ đĩa theo hướng dẫn P0. Giữ phiên Bash của GO-MO-P0 từ gốc dự án, chờ Oozie NORMAL, MySQL và Kafka sẵn sàng. Chọn tên mới để không ghi đè bằng chứng. Ví dụ dưới đây chỉ chạy trong bản sao, với quyền root như P2.

```bash
set -eu
test "$WSL_DISTRO_NAME" = GO-MO-P0
export P3_RUN=p3_trial01
base=tests/runtime/lambda2_a18
out=$base/$P3_RUN
mkdir "$out"
(cd "$base/v1" && bash M00/stack.sh start) > "$out/start.json"
bash lambda2/p3/run.sh watch &
monitor=$!
until test -s "$out/watch.jsonl"; do kill -0 "$monitor"; sleep 1; done
for step in archive transport engine contract stream check scenarios recover; do
    bash lambda2/p3/run.sh "$step"
done
bash lambda2/drill.sh lambda2_a18 unit > "$out/regression.log" 2>&1
touch "$out/finish"
wait "$monitor"
bash lambda2/p3/run.sh audit
```

Các bước `transport` và `engine` chủ động ngắt tiến trình con của đợt thử. Chỉ chạy với luồng hữu hạn được chuẩn bị cho bộ thử này. `recover` đòi Clean còn đủ từ offset 0. Nếu retention làm mất dữ liệu, giữ bằng chứng và chạy đợt mới từ nguồn đã xác minh. Không đặt lại offset cũ. Khi phiên WSL bị ngắt, giữ thư mục cũ, ghi trạng thái và mẫu giám sát mới vào thư mục cùng tên có hậu tố `_resume`. Chạy kiểm toán bằng tên đợt ban đầu.

## Quay lui

Ngừng phát thử và dừng các lệnh P3 đang chạy trong phiên riêng. Ghi tệp `finish` cho trình theo dõi, đợi nó kết thúc và kiểm tra V1 ở 8767 cùng 21 offset. Để quay lại chính sách mặc định tại biên 15 phút, dùng `switch(db,stream,boundary,Rules())`. Giữ DB, các topic, khóa và nhật ký để điều tra. Chỉ thu hồi dịch vụ tạm thuộc bản sao sau khi không còn công việc đang chạy. Không gọi lệnh dừng toàn WSL hay cụm chính.
