# Đối chiếu V1 sau thay đổi VHDX ngày 21/12/2026

[Kết quả phục hồi và nghiệm thu riêng theo P0-R1](P0_R1.md)

**Dữ liệu kiểm tra khớp. Mốc nguyên trạng P0 và chuyển chính thức vẫn HOLD.** [Biên nhận từng khối](../runtime/lambda2_a18/p8-v1-reconciliation.json) giữ cả hai mã SHA-256. Không đặt lại thời gian tệp hoặc thay mốc gốc.

## Phát hiện

Windows ghi nhận đưa VHDX vào sử dụng lúc 01h46m16 giờ Việt Nam. Superblock ext4 ghi lần mount 01h46m28. Mẫu thay đổi phù hợp với việc WSL mở hệ thống tệp và phục hồi nhật ký. Chưa xác định tác nhân khởi động. Tệp nhỏ hơn 8 MiB, số khối cấp phát không đổi. Cả 248 tệp nguồn đều khớp.

| Kiểm tra | Kết quả |
|---|---|
| [Đọc ảnh P0 đã xác minh và VHDX hiện tại](../runtime/lambda2_a18/p8-sector-map.json) | Đối chiếu đủ 18.531 khối cấp phát 1 MiB theo BAT. 42 khối khác ở 805 vị trí 4 KiB. Không đồng nghĩa mất 42 MiB. |
| [Ánh xạ ext4 trước phục hồi](../runtime/lambda2_a18/p8-ext4-map.json) | 450 khối bảng inode, 284 nhật ký, 29 bitmap khối, 27 thư mục, 6 bitmap inode, 5 mô tả nhóm, 3 chỉ mục extent, 1 superblock. Không có khối nội dung tệp thường trong tập chênh lệch. |
| [Phục hồi nhật ký P0](../runtime/lambda2_a18/p8-journal-check.json) | P0 có cờ cần phục hồi. Chỉ chạy e2fsck journal_only trên tệp metadata thưa trong RAM GO-MO-P0. 282/805 vị trí khớp lại, còn 523 vị trí và một bitmap khác ngoài tập ban đầu. Không còn orphan hoặc giao dịch chờ trong ảnh metadata thử. |
| [Sau phát lại](../runtime/lambda2_a18/p8-post-map.json) | 643 inode khác trường thời gian đọc và checksum. 12 inode còn lại thuộc /, /init, /etc và cache ldconfig. Không phát hiện inode khác trong /var/lib/gomo, /var/lib/mysql, /opt/gomo. Hai khối thư mục còn khác thuộc /etc và /var/cache/ldconfig. |
| [SQLite](../runtime/lambda2_a18/p8-business-compare.json) | dashboard, archive, raw, clean và aggregation qua quick_check. Cùng schema bảng và 5.438.760 hàng trong 124 bảng. [So từng trang](../runtime/lambda2_a18/p8-sqlite-pages.json) chỉ khác byte 27, 43, 95 tính từ 0 trong header trang đầu ở mỗi kho. |
| [Kafka](../runtime/lambda2_a18/p8-kafka-committed.json) | Đọc bản ghi commit trong ba phân vùng __consumer_offsets. 21/21 vị trí G01–G07 trùng P0 và mốc cuối recovery-point-offset-checkpoint. |

Không gắn VHDX, không sửa ảnh gốc, không áp dụng nhật ký VHDX vào ảnh. Đây là kiểm tra cấu trúc ext4 trên bố cục cụ thể và kiểm tra nội dung năm kho cùng Kafka. Không thay thế bài khởi động phục hồi hoàn chỉnh hoặc truy vấn từng bảng Hive/MySQL. [Đánh giá rút gọn](../runtime/lambda2_a18/short-acceptance/1797793857216356500.json) còn 7/8 nhóm. P6_other yêu cầu cùng kích thước và thời gian sửa VHDX. Cần quyết định chấp nhận mốc bổ sung có kiểm soát sau khi làm rõ sự kiện. Giữ ảnh P0 để quay lui. Không cần phục hồi đè dữ liệu dựa trên kết quả này.

## Chạy lại

Từ gốc dự án, khi GO-MO tắt và GO-MO-P0 đang chạy, dùng `python -B tests/p8_disk_audit/review.py` để xác minh lại SHA-256 và các biên nhận. Nếu ảnh thay đổi lần nữa, dừng, tạo hồ sơ mới và không sử dụng kết luận này cho phiên mới.

Để tái tạo phân tích trong bản sao thư mục bằng chứng với cùng ảnh và bố cục, chạy lần lượt scan.py, inspect_ext.py, journal.py, inspect_ext.py --post, business.py và review.py trong thư mục tests/p8_disk_audit từ gốc dự án. Chạy journal.py bằng Python 3 trên GO-MO-P0 có ít nhất 1,5 GiB trống trong /dev/shm. Các bước còn lại dùng Python Windows. Phân tích phụ thuộc bố cục đã biết của đúng cặp ảnh này. Hai tệp p8-old-blocks.tmp và p8-replayed.tmp chứa metadata nhạy cảm, chỉ giữ trong lúc kiểm tra.
