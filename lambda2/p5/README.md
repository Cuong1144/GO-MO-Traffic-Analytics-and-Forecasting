# P5 · Xử lý lô theo giờ và ngày trên bản sao GO-MO-P0

[Kế hoạch 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md) · [Nghiệm thu P5](NGHIEM_THU.md) · [Thiết lập bản sao](../README.md)

Đây là đợt chạy hữu hạn trên cùng máy Windows. GO-MO-P0 có ổ VHDX riêng tại `tests/runtime/lambda2_a18/clone`. Hai WSL dùng chung tài nguyên máy và các cổng dịch vụ. Trước khi mở bản sao, kiểm tra `wsl.exe -l -v`. Nếu GO-MO đang hoạt động, giữ nguyên GO-MO và hoãn chạy tại máy này.

## Dữ liệu và ranh giới

- [run.sh](run.sh) dùng mã V1 đóng băng tại `tests/runtime/lambda2_a18/v1`, thư viện P2 và các mốc P3 đã xác minh. [common.py](common.py) kiểm tra kết quả P2–P4, tên đợt, thư mục thực, tiến trình và cổng. Đợt đầu có tên `p5`. SQLite nằm trong `/var/lib/gomo/v2/p5`, bằng chứng nằm trong `tests/runtime/lambda2_a18/p5`. Giữ riêng dữ liệu runtime và VHDX.
- [produce.py](produce.py) dựng lại 12 mốc W2 của `sim_e2e_20261215`, kiểm tra mã băm P3 rồi phát lên `gomo.v2.p5.traffic.15m`. [g08.py](g08.py) dùng group `gomo.v2.p5.g08` với một worker giữ khóa, tự gán ba partition. SQLite lưu dữ liệu và vị trí đọc trong cùng giao dịch trước khi commit Kafka. Lượt thử đầu dừng ở 4.500 bản ghi. Hạn mốc đầu tính từ lần mở sổ cộng 30 phút, các mốc tiếp theo cách nhau 15 phút. Đồng hồ thử tách khỏi ngày đo năm 2022.
- [storage.py](storage.py) lưu ORC Snappy và đọc lại trước khi ghi biên nhận. Dữ liệu dưới `/gomo/v2/p5`. Các bước sau chỉ đọc bản có marker và checksum khớp. [clean.py](clean.py) ghép snapshot P2 tại thời điểm đo, kiểm tra toàn bộ khóa và giá trị qua Hive `gomo_p5.clean`. Giờ UTC là khóa, nhãn Madrid chứa độ lệch múi giờ. Mốc thiếu chờ đến hạn, quá hạn bị cách ly. Giờ đã lưu có `_G08_RECEIPT`. Giờ đạt kiểm tra có `_CLEAN_READY`.
- [reconcile.py](reconcile.py) xác minh liên kết G01 bằng mã M08 cũ và kiểm tra độc lập G08, đọc lại nguồn Raw của P2. [reports.hql](reports.hql) tính các đầu ra Pig bằng Hive trên các bản ghi có thứ tự UTC. [reports.py](reports.py) so kết quả với Pig lưu trữ và bộ kiểm tra M08. Tổng ngày chỉ bao gồm các giờ có trong phiên. Dữ liệu thử M09 ở phạm vi riêng. Tệp TSV cục bộ được lưu theo mã băm truy vấn và đầu vào, mỗi lượt thực thi SQL mới dùng một thư mục mới.
- [recovery.py](recovery.py) dùng mô hình M09 đã ghim và kiểm tra mã băm. Trong phiên chuẩn chỉ có 12 mốc, ngắn hơn cửa sổ 16 mốc của mô hình. M07 chạy Clean cho phiên này. Thử khôi phục dùng riêng 16 mốc giả lập với 24 ID của checkpoint. [jobs.py](jobs.py) tách yêu cầu M10 vào sổ riêng chỉ chứa tham chiếu Clean. Thử lỗi M10 dùng tiến trình con thay thế. Không gửi dự báo mới cho M10 V1.
- [timer.sh](timer.sh) tạo timer systemd dùng một lần. Mỗi lần đánh thức quét lại sổ việc theo stream, giờ hoặc DAY, mã phiên và thế hệ. Một tiến trình giữ khóa cục bộ trong suốt lượt quét. Sau khi tiến trình mất, lần sau nhận lại việc dở, kiểm tra kết quả, ghi marker cuối cùng. [check.py](check.py) chỉ dùng để thử lỗi và kiểm tra phát lại. [audit.py](audit.py) kiểm tra các dịch vụ V1, Kafka, Oozie và marker trước khi đóng.

## Chạy lại với tên đợt mới

Dùng Bash root trong GO-MO-P0 tại gốc dự án. Cần dữ liệu P0–P4, 10 dịch vụ hạ tầng của bản sao sẵn sàng và chưa có worker V1 thử đang chạy. Giữ terminal mở. Chọn tên đợt mới dài tối đa 15 ký tự, bắt đầu bằng p5. Mỗi lệnh yêu cầu bước trước đạt.

```bash
set -eu
test "$WSL_DISTRO_NAME" = GO-MO-P0
export P5_RUN=p5_trial01
base=tests/runtime/lambda2_a18
out=$base/$P5_RUN
mkdir "$out"
(cd "$base/v1" && bash M00/stack.sh start) > "$out/start.json"
bash lambda2/p5/run.sh watch &
monitor=$!
until test -s "$out/watch.jsonl"; do kill -0 "$monitor"; sleep 1; done
bash lambda2/p5/run.sh produce
bash lambda2/p5/timer.sh g08 --pause
bash lambda2/p5/timer.sh g08
for step in clean reconcile reports recovery; do
    bash lambda2/p5/run.sh "$step"
done
bash lambda2/p5/run.sh check faults
bash lambda2/p5/timer.sh jobs
bash lambda2/p5/run.sh check
bash lambda2/p5/run.sh check repeat
bash lambda2/drill.sh lambda2_a18 unit > "$out/regression.log" 2>&1
touch "$out/finish"
wait "$monitor"
bash lambda2/p5/run.sh audit
```

Trên Windows, chạy thêm `python -B -m unittest lambda2.test_phases`. Trong thử lỗi, mã thoát 23 ở tiến trình con M06 và 17 ở nhánh M09 là có chủ đích. Chỉ chấp nhận nếu có đủ kết quả PASS đến bước kiểm toán.

## Quay lui

Ngừng gọi timer mới. Kiểm tra `systemctl list-units 'gomo-v2-p5*'` trong bản sao. Nếu timer của đúng đợt còn chờ, chỉ dừng timer đó và đợi worker đang ghi kết thúc. Giữ sổ SQLite, offset và các tệp dở để đối chiếu. Không xóa marker hay ghi đè phân vùng cũ. Khi sai checksum, tách sang đợt mới sau khi xác định nguyên nhân. Kiểm tra V1 qua M11/M17 trước khi đóng bản sao. G01 → M02 → Flume → Oozie của V1 giữ nguyên quyền xử lý. Không cài lịch thường trực và không chuyển quyền phục vụ ở P5.
