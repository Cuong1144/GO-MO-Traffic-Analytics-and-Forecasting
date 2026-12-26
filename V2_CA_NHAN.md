# GO-MO Lambda V2 · Bản chính thức cho dự án cá nhân

[Sơ đồ V2](pipeline-go-mo-lambda-2.html) · [Phân rã kiến trúc](PHAN_RA_KIEN_TRUC_GO_MO.md) · [Phiên bản dự phòng](PHAN_RA_KIEN_TRUC_GO_MO_V1.md)

V2 chạy trong WSL2 `GO-MO-R1-LAB` trên Windows. P0 đã gỡ. V1 là bản dự phòng. Các lệnh dưới đây chạy từ thư mục gốc trong PowerShell trên máy đã cài sẵn dịch vụ.

## Xem kết quả

```powershell
python gomo.py
```

- [Trang chính](http://127.0.0.1:28888/) cập nhật mỗi 3 giây. Nút **Xem lại 180 phút** chỉ phát lại biểu đồ trong trình duyệt.
- [Chi tiết](http://127.0.0.1:28888/details) giữ bản đã xác minh. Khi mã luồng khác trang chính, xem [trạng thái](http://127.0.0.1:28888/api/runtime) để biết lượt nào đang chạy.
- Mở lại địa chỉ nếu giao diện đã chạy. Dùng Ctrl+C để đóng giao diện. Tránh `wsl --shutdown` vì lệnh này dừng mọi distro.

## Chạy lượt mô phỏng mới

Lệnh mặc định chỉ mở giao diện. Khi không có phiên dashboard chính, dùng `python gomo.py --status` để kiểm tra hàng đợi. Nếu rảnh, dùng `python gomo.py --replay ID` với ID mới gồm 1–40 ký tự chữ cái ASCII, chữ số, `-` hoặc `_`. Đợi dịch vụ nạp dữ liệu khi khởi động nguội.

Trình khởi động yêu cầu ổ chứa V2 còn ít nhất 26 GiB và ổ hệ thống còn 18 GiB.

**Không xóa toàn bộ tests/runtime hoặc M00/runtime khi dọn dẹp.** Giữ `tests/runtime/v2-official/ext4.vhdx` (V2), `tests/runtime/lambda2_a18/cold.vhdx.gz` cùng `cold.json` (ảnh phục hồi và thông tin kiểm tra) và `M00/runtime/wsl` (V1). Không xóa đĩa WSL bằng lệnh dọn tệp thông thường. Dùng `wsl.exe -l -v` để kiểm tra trạng thái.

## Xác minh

[Lượt e2e4355](PHAN_RA_KIEN_TRUC_GO_MO.md#kafka-tests) phục hồi bản trước sau khi gỡ P0. Ba lần gọi `/data` đầu trả 503 rồi tự phục hồi. Lệnh sau cần nhật ký cục bộ của lượt này.

```powershell
python -B -c "import sys;sys.path.insert(0,'tests/cleanlab');from audit import BASE,simulation;print(simulation(BASE/'e2e4355',verify_recovery=True))"
```

Khi hàng đợi rảnh, có thể đóng giao diện và [chạy V1 dự phòng](README.vi.md#chuẩn-bị-dữ-liệu-và-chạy-v1-dự-phòng). Phạm vi nghiệm thu là dự án cá nhân. Trạng thái production vẫn là HOLD.
