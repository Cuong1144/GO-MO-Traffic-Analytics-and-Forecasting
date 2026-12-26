# Đối chiếu V1 sau thay đổi VHDX ngày 21/12/2026

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

[Kết quả phục hồi và nghiệm thu riêng theo P0-R1](P0_R1.md)

Dữ liệu nghiệp vụ được kiểm tra vẫn khớp sau thay đổi VHDX. Ảnh đĩa khác bản gốc nên chưa thể kết luận P0 nguyên trạng.

| Kiểm tra | Kết quả |
|---|---|
| Đọc ảnh P0 đã xác minh và VHDX hiện tại | Đối chiếu đủ 18.531 khối cấp phát 1 MiB theo BAT. 42 khối khác ở 805 vị trí 4 KiB. Không đồng nghĩa mất 42 MiB. |
| Ánh xạ ext4 trước phục hồi | 450 khối bảng inode, 284 nhật ký, 29 bitmap khối, 27 thư mục, 6 bitmap inode, 5 mô tả nhóm, 3 chỉ mục extent, 1 superblock. Không có khối nội dung tệp thường trong tập chênh lệch. |
| Phục hồi nhật ký P0 | P0 có cờ cần phục hồi. Chỉ chạy e2fsck journal_only trên tệp metadata thưa trong RAM GO-MO-P0. 282/805 vị trí khớp lại, còn 523 vị trí và một bitmap khác ngoài tập ban đầu. Không còn orphan hoặc giao dịch chờ trong ảnh metadata thử. |
| Sau phát lại | 643 inode khác trường thời gian đọc và checksum. 12 inode còn lại thuộc /, /init, /etc và cache ldconfig. Không phát hiện inode khác trong /var/lib/gomo, /var/lib/mysql, /opt/gomo. Hai khối thư mục còn khác thuộc /etc và /var/cache/ldconfig. |
| SQLite | dashboard, archive, raw, clean và aggregation qua quick_check. Cùng schema bảng và 5.438.760 hàng trong 124 bảng. So từng trang chỉ khác byte 27, 43, 95 tính từ 0 trong header trang đầu ở mỗi kho. |
| Kafka | Đọc bản ghi commit trong ba phân vùng __consumer_offsets. 21/21 vị trí G01–G07 trùng P0 và mốc cuối recovery-point-offset-checkpoint. |

Không gắn VHDX, không sửa ảnh gốc, không áp dụng nhật ký VHDX vào ảnh. Đây là kiểm tra cấu trúc ext4 trên bố cục cụ thể và kiểm tra nội dung năm kho cùng Kafka. Không thay thế bài khởi động phục hồi hoàn chỉnh hoặc truy vấn từng bảng Hive/MySQL. Đánh giá rút gọn còn 7/8 nhóm. P6_other yêu cầu cùng kích thước và thời gian sửa VHDX. Cần quyết định chấp nhận mốc bổ sung có kiểm soát sau khi làm rõ sự kiện. Giữ ảnh P0 để quay lui. Không cần phục hồi đè dữ liệu dựa trên kết quả này.

Xem [quét ảnh](scan.py), [kiểm tra ext4](inspect_ext.py), [nhật ký](journal.py) và [đối chiếu nghiệp vụ](business.py). Các ảnh và nhật ký cục bộ nằm ngoài Git.
