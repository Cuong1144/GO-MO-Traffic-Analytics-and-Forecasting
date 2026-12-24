# Kế hoạch chuyển đổi GO-MO sang Lambda 2.0

> Kế hoạch lịch sử. Từ 24/12/2026, [V2 cá nhân](V2_CA_NHAN.md) đã qua khởi động nguội sau khi gỡ P0. V1 được giữ dự phòng. [Kiến trúc thực thi](PHAN_RA_KIEN_TRUC_GO_MO.md) phân biệt đường đã chạy và các nhánh mở rộng.

**Cập nhật ngày 20/12/2026.** GO-MO-P0 đã [đạt 8/8 nhóm nghiệm thu](lambda2/p6/NGHIEM_THU_RUT_GON.md) theo [quy trình rút gọn cho laptop](lambda2/p6/DE_XUAT_T06_LAPTOP.md). V1 vẫn phục vụ. V2 chỉ nhận các lượt đọc thử. Phiên bản ứng dụng và phiên bản schema là hai khái niệm riêng.

**Phạm vi nghiệm thu.** Trên bản sao, thay phép chờ liên tục 24 giờ và 7 ngày bằng các bài độc lập ở P6–P8 dưới đây. Mỗi bài có mã phiên, số liệu gốc và kết luận riêng. Chỉ chạy lại bài chưa đạt, không ghép thời gian hai phiên hoặc sửa biên bản cũ. Phân biệt giờ dữ liệu với giờ theo đồng hồ. Không thu ngắn thời hạn giữ dữ liệu, cửa sổ nghiệp vụ, lịch vận hành hoặc thay đổi điều kiện gỡ dịch vụ thật. Kết quả rút gọn không xác nhận độ bền 24 giờ hay một tuần và không cấp quyền chuyển thật.

[Sơ đồ V1 khi lập kế hoạch](pipeline-go-mo-lambda.html) · [Thiết kế đích ban đầu](pipeline-go-mo-lambda-2-plan.html) · [Phân rã V2 hiện hành](PHAN_RA_KIEN_TRUC_GO_MO.md) · [Nghiệm thu gốc](tests/NGHIEM_THU_07.md)

## 1. Mục tiêu và giới hạn

**Giữ V1 phục vụ trong khi V2 xử lý cùng dữ liệu ở vùng riêng.** Chuyển quyền công bố từng loại kết quả theo luồng và mốc thời gian. Đường cũ chỉ được nghỉ khi đường mới qua kiểm thử và đã diễn tập quay lại. Không gộp thay công nghệ, đổi mô hình và đổi chính sách chất lượng vào cùng một lần chuyển.

| Chức năng phải giữ | Cam kết trong quá trình chuyển | Cách phát hiện vi phạm |
|---|---|---|
| Tiếp nhận | M13 tiếp tục nhận dữ liệu cảm biến, mô phỏng và CSV. Giữ một nơi phát Raw. | Đối chiếu ACK, event_id, khoảng offset và Raw đã lưu theo partition. Phân biệt bản gửi lại với sự kiện duy nhất. |
| Thống kê | W1 tiếp tục công bố từng phút, giữ thống kê 5/15/30/60 phút, số liệu toàn mạng, cảm biến và tổng ngày. | So từng ID, phút, số mẫu hợp lệ, trạng thái thiếu và tổng. Không coi API trả 200 với dữ liệu cũ là đạt. |
| Dự báo | Không mất một mốc đủ điều kiện, không trộn hai phiên, giữ tra cứu theo forecast_id. | So 12 chân trời × 4.439 ID, cả hai chỉ số, mốc gốc, mốc đích, độ phủ, checkpoint và thời điểm công bố. |
| Batch, M09 và lịch sử | Mỗi giờ có một bản chính thức cho mỗi phiên bản đầu vào. Giữ các phiên đã lưu, phân tích ngày, khả năng chạy lại và dự phòng Clean. | Theo dõi danh sách giờ đã chốt, nguồn từng ô, checksum, các lần chờ và kết quả đã xác minh. |
| M11, M17 và công cụ vận hành | Giữ URL cũ, bộ lọc, cảnh báo, lịch sử, demo và lệnh vận hành cũ trong thời gian tương thích. | Thăm dò từ phía người dùng xuyên suốt chuyển đổi. Kiểm tra trạng thái từng khối, dữ liệu có cập nhật và thời gian gián đoạn thực tế. |

Mục tiêu là **không dừng có kế hoạch các chức năng đang phục vụ**, không mất sự kiện đã xác nhận trong phạm vi dữ liệu còn phục hồi được và không tăng tổng do xử lý lại. Máy WSL2 duy nhất, một broker và một ổ đĩa không bảo đảm dịch vụ liên tục khi mất máy. Nếu không đủ bộ nhớ, dung lượng hoặc đường chuyển truy cập an toàn, giữ V1 và thử V2 trên máy phụ. Không ép chuyển để kịp lịch.

## 2. Điểm phụ thuộc phải xử lý trước

| Hiện trạng trong mã | Hệ quả đối với kế hoạch |
|---|---|
| [M00](M00/stack.py) kiểm tra chung 10 dịch vụ hạ tầng, 7 nhóm và M11/M17. Lệnh publish đòi trạng thái ready chung. | Viết bộ quản lý V2 độc lập. Chưa thêm G08 vào danh sách dịch vụ bắt buộc của V1. Không dùng stop toàn hệ thống. |
| [M12](M12/clients.py) dùng chung prefix cho topic và group. [M14](M14/worker.py), [M15](M15/worker.py), [M16](M16/worker.py) khóa tiến trình, giữ đủ ba partition. | Tách cấu hình topic đọc, group, topic ghi và đường dẫn khóa. Một worker thử không được gia nhập group V1 dù chỉ vài giây. |
| [G01](M16/raw.py) vừa lưu nguồn vừa chuyển giờ đủ dữ liệu sang Flume. [Cấu hình mẫu](M00/g01.json) trỏ tới [12 ID](M00/g01-sensors.json). | Kiểm tra cấu hình thực tế khi bắt đầu. Không lấy 12 ID làm danh mục toàn mạng hoặc tự đổi luồng đang chạy sang 4.439 ID. |
| [G05](M15/window.py) kiểm tra schema W2 bằng 1 và mã băm nội dung. [G01](M16/raw.py) cũng kiểm tra schema Raw. | Giữ Raw v1 trong đợt này. Cô lập W2 mới, chuẩn bị bên đọc trước bên ghi. Không đẩy bản ghi mở rộng vào topic cũ. |
| [M08](M08/sources.py) xác minh đường dẫn Oozie, biên nhận G01 và chính sách làm tròn. [Kiểm thử toàn hệ thống](tests/check_full_pipeline.py) kiểm tra cả action Pig và forecast-m10. | Giữ bộ thử V1. Thêm bộ đọc biên nhận V2 và kiểm thử kết quả tương đương, không bỏ kiểm tra cũ chỉ để có báo cáo đạt. |
| [M11](M11/realtime.py) trực tiếp giữ cổng 8767 theo cấu hình M00. G03/G05/G06 ghi chung dashboard.sqlite. | Tách phiên bản máy chủ và dữ liệu. Không thay tệp SQLite đang mở, không cho hai tiến trình tranh cổng. |
| [M07](M07/workflow.xml) chờ M10 trước M09. [M09](M09/README.md) chỉ hỗ trợ 24 ID, hai chỉ số. | Tách lỗi M10 trong bản mới, đồng thời duy trì các lượt dự báo Batch mà người dùng đang dùng. Không coi M09 có thể điền đủ toàn mạng. |

## 3. Cách chạy song song

### Tách tài nguyên

Các tên dưới đây là quy ước đề xuất. Kiểm tra trùng tên và dung lượng trước khi tạo.

| Tài nguyên | V1 giữ nguyên | V2 chạy thử |
|---|---|---|
| Mã và tiến trình | Thư mục, cấu hình và unit hiện tại | Bản phát hành cố định ở thư mục riêng, unit và khóa có tiền tố gomo-v2. Không sửa tại chỗ các tệp mà V1 có thể nạp khi chạy lại. |
| Kafka | Topic và group gốc, giữ ba partition | Đọc Raw bằng group độc lập hoặc dùng bản sao đã kiểm chứng. Ghi riêng gomo.v2.traffic.clean, gomo.v2.traffic.15m, gomo.v2.forecast, gomo.v2.dlq. G08 có group riêng. |
| Trạng thái | /var/lib/gomo/m14–m16 và hàng đợi của V1 | /var/lib/gomo/v2/&lt;group&gt;/, khóa, checkpoint, outbox, nhật ký và M17 riêng. |
| HDFS và Hive | Giữ nguyên marker, bảng, thư mục Oozie, Flume và kết quả cũ | /gomo/v2/ với vùng staging và published, database Hive riêng. Không ghi marker có thể kích hoạt V1. |
| Phục vụ | M11 cũ ở 8767 và SQLite | MySQL gomo_serving_v2 riêng quyền và giới hạn kết nối. M11 thử ở cổng trống, ví dụ 18767. Không sửa bảng Hive Metastore. |
| Nguồn chuẩn để so sánh | Raw, snapshot và checkpoint đã khóa | Cùng tập khóa, thời gian sự kiện, ID, phiên bản chính sách và điểm dừng của từng partition. Không so offset số học giữa hai topic khác nhau. |

Không bật thêm producer gửi lại dữ liệu vào Raw thật. Bắt đầu bằng replay tách biệt. Khi đủ tài nguyên, cho V2 đọc cùng Raw ở chế độ chỉ đọc và lưu kết quả riêng. Tên topic V2 có thể trở thành tên vật lý chính thức qua cấu hình, tránh đổi tên hoặc sao chép topic chỉ để giống sơ đồ.

### Quyền công bố

- Duy trì bảng định tuyến theo luồng, loại kết quả, mốc UTC bắt đầu hiệu lực và số thế hệ. Các loại gồm W1, dự báo, lưu trữ dự báo và báo cáo giờ. Bản đang chạy thử không được cập nhật bảng hoặc đường dẫn chính thức.
- Dùng một giao dịch để kiểm tra thế hệ cũ và chuyển con trỏ đọc. Tác vụ đến muộn của thế hệ cũ không được ghi đè con trỏ mới. Đọc các bảng thuộc cùng một phiên trong cùng giao dịch. Với HDFS, đặt kết quả ở đường dẫn bất biến rồi đổi tham chiếu sau xác minh.
- Nếu V1 chưa hiểu cơ chế này, giữ các đích V1 và V2 riêng tuyệt đối. Đặt quyền lựa chọn ở bộ đọc hoặc cổng truy cập phía trước. Không dựa vào một khóa mới mà tiến trình cũ không kiểm tra.
- Ghi nhật ký mỗi lần chuyển gồm mã bản phát hành, luồng, mốc UTC, offset từng partition, snapshot, checkpoint, kết quả đối chiếu, chủ cũ, chủ mới và quyết định quay lại.

## 4. Kế hoạch thực hiện theo giai đoạn

Ước tính cho một người phát triển đã quen mã nguồn. Đây là ngày công tham khảo, chưa gồm thời gian chờ hạ tầng, theo dõi dài ngày hoặc triển khai HA. Mỗi giai đoạn chỉ được chuyển sang bước phụ thuộc tiếp theo khi có bằng chứng đạt.

### P0 · Khóa phiên bản gốc và thử phục hồi — 2 đến 3 ngày

1. Kiểm kê chỉ đọc phiên bản đang chạy trên WSL, cấu hình thực tế, unit, PID, lệnh M13, cổng, topic, group, offset, dữ liệu chờ, lịch Oozie và các đường dẫn HDFS. Xác định các chức năng thực sự có người dùng. Không coi cấu hình trên đĩa là bằng chứng dịch vụ đang chạy.
2. Lưu bản phát hành V1 có thể chạy lại. Cây làm việc hiện có nhiều thay đổi và tệp chưa được Git theo dõi, kể cả M12–M17. Chụp đúng nội dung và checksum, không chỉ lưu mã commit. Tách bí mật, bản sao dữ liệu và checkpoint khỏi Git.
3. Sao lưu nhất quán bằng SQLite Backup API, MySQL theo cơ chế snapshot phù hợp, HDFS theo manifest, cùng cấu hình Kafka, trạng thái cục bộ, offset, hàng đợi và mã băm mô hình. Lưu bản sao ở thiết bị khác và phục hồi thử trong môi trường tách biệt. Không chép riêng tệp .sqlite đang dùng WAL.
4. Đo mốc ban đầu dưới tải thật và tải mô phỏng. Ghi P50/P95/P99, số mẫu, độ trễ cửa sổ, ACK, lỗi API, độ cũ dữ liệu, CPU, RAM, I/O, đĩa trống, tốc độ đọc bù và tăng trưởng log. Ghi riêng tải khi chạy đồng thời Batch.

**Đạt khi** phục hồi thử đọc được các phiên cũ, không có lỗ hổng offset chưa giải thích, có số liệu gốc và đủ tài nguyên cho V2. **Nếu không đạt**, chỉ dùng dữ liệu sao chép hoặc máy phụ, V1 tiếp tục hoạt động.

### P1 · Cô lập môi trường và quản lý vòng đời — 3 đến 5 ngày

1. Tạo cấu hình triển khai riêng cho V2. Thử với topic mô phỏng, xác minh không có lệnh ghi vào topic, DB, marker và group V1. Giới hạn CPU, RAM và I/O của tiến trình thử.
2. Mở rộng M00 với các chế độ xem, trực tiếp, dự báo, Batch, khôi phục và đầy đủ. Khai báo phụ thuộc, kiểm tra sẵn sàng theo chức năng, số tác vụ đang dùng dịch vụ chung, thứ tự dừng, thời hạn chờ và lưu trạng thái. Giữ hành vi lệnh cũ cho V1.
3. Cập nhật [keep-stack.sh](M00/keep-stack.sh) trong bản V2 cho các chế độ không có M11/G01. M17 phân biệt tắt chủ động, chờ lịch, khởi tạo W3, đọc bù, suy giảm và lỗi. Theo dõi tuổi backlog kể cả khi chủ động tắt.
4. Thử trạng thái 21 vị trí cho V1 và 24 vị trí khi V2 dùng đủ 8 nhóm × 3 partition. Không bắt G08 luôn có consumer. Kiểm tra khởi động lặp, dừng một chế độ còn chế độ khác, giữ Kafka đến cuối để commit.

**Đạt khi** V2 chạy, dừng và khởi động lại độc lập, không gây rebalance V1 hay thay đổi kết quả hiện hành. Thử mất Hive qua môi trường riêng hoặc mô phỏng lỗi kết nối của V2. **Quay lại** bằng cách dừng riêng unit V2, giữ checkpoint, không gọi stop toàn cụm.

### P2 · Tạo đường lưu Raw và kho phục vụ tương thích — 4 đến 6 ngày

1. Chạy G01 V2 chỉ lưu Raw, không gọi Flume. So tập offset, checksum nội dung, khóa và sự kiện gửi lại. Giữ G01 V1 chuyển lô cho đến khi G08 và Batch mới đạt.
2. Viết M03 Python nhập Sensors thành snapshot mới khi nội dung đổi. So tập ID, thuộc tính, khoảng hiệu lực, số bản ghi và quy tắc ghép với snapshot Sqoop. Hỗ trợ đọc snapshot lịch sử. Không đổi danh mục giữa một cửa sổ W3 đang hoạt động.
3. Tạo bảng MySQL cho thống kê, phiên dự báo, chi tiết dự báo, kết quả giờ, trạng thái công bố và phiên hiệu chỉnh. Tạo khóa duy nhất, chỉ mục truy vấn và cột phiên bản. Phân quyền riêng. Giới hạn tải để không làm chậm Metastore dùng chung.
4. Nạp bản lịch sử từ snapshot SQLite và các bản HDFS đã công bố. Ghi mốc chốt của từng nguồn rồi đọc bù phần phát sinh trong lúc sao chép. Chỉ định nguồn sở hữu từng luồng, tránh nhập một phiên từ cả Kafka và HDFS. Giữ ánh xạ ID dự báo cũ.
5. Dựng M11 V2 với hai bộ đọc tương thích và khả năng chọn theo chức năng. Kiểm tra giao diện, API, mã lỗi, bộ lọc, giờ Madrid, bản dự báo cũ, trạng thái W3, raw_preview và M17. Tách tác vụ nhập M08 khỏi đường trả API.

**Đạt khi** kết quả lịch sử và phần đọc bù khớp ở cùng mốc, M11 V1 vẫn là nơi phục vụ. **Quay lại** bằng cách tắt trình nhập và M11 V2, giữ kho thử để điều tra.

### P3 · Chuyển xử lý phút và chuẩn hóa W2 trong vùng thử — 4 đến 6 ngày

1. Giữ M13 và Raw v1. G02 V2 đọc Raw độc lập. Giai đoạn đầu sao chép chính sách V1 trước khi thay ngưỡng. Cùng khóa và event_id thì xử lý một lần, nội dung xung đột chuyển vào DLQ riêng.
2. G03 dùng bộ đệm vòng, tổng và số mẫu hợp lệ. Nạp tối thiểu 60 phút cùng dữ liệu tổng ngày liên quan. Ghi trạng thái, offset kế tiếp và hàng đợi đầu ra bền vững trong cùng giao dịch cục bộ. Công bố MySQL theo lô có khóa chống trùng, chỉ đổi phiên sau khi đủ lô.
3. Định nghĩa hợp đồng W2 mở rộng. Giữ đơn vị, cờ gốc, số nhận, số hợp lệ, tổng trước làm tròn, giá trị mô hình, mã băm đầu vào, phiên bản metadata và chất lượng. Với nguồn 15 phút, giữ ý nghĩa cờ gốc, không tổng hợp lần hai. So chuẩn V1 bằng cùng quy tắc làm tròn nửa lên.
4. Hoàn thành bộ giải mã và bộ mẫu thử cho G05 và G08 trước khi bật G04 mới. Kiểm tra G05 V1 vẫn nhận topic cũ. Không đổi schema đang chạy. Giữ một worker mỗi nhóm đến khi có kiểm thử chuyển quyền theo partition.
5. Tách thay đổi nghiệp vụ thành cờ riêng. Thử watermark theo từng partition, xử lý partition im lặng, hạn chốt luồng trực tiếp và mốc kết thúc riêng cho replay. Cửa sổ thiếu có trạng thái riêng, bảo tồn NULL và không chặn giờ sau. M17 lưu bằng chứng hiệu chỉnh, tính lại theo phiên bản, giữ nguyên dự báo quá khứ.

**Đạt khi** W1/W2 khớp từng ID và từng mốc trong chế độ tương thích. Trường hợp đổi chính sách phải có kết quả kỳ vọng độc lập. Thử bản muộn, khoảng trống hoàn toàn, gửi trùng và dừng sau khi ghi nhưng trước commit. **Quay lại** bằng cách dừng đường xử lý V2 hoặc tắt từng cờ ở biên cửa sổ, không xóa trạng thái.

### P4 · Dự báo và lưu dự báo độc lập — 3 đến 5 ngày

1. G05 dùng SQLite riêng. Khôi phục 11 mốc trước từ 15m hoặc Clean đã xác minh với đúng thứ tự ID và phiên bản. Đợi mốc thứ 12, giữ nguyên checkpoint, mặt nạ thiếu và ngưỡng đang dùng. Không phát lượt khởi tạo lịch sử dưới dạng dự báo mới.
2. Giữ giờ gốc, giờ kết thúc W2, giờ đích và giờ công bố riêng. Kiểm tra cửa sổ 12:45–13:00, giờ đổi mùa Madrid và việc bỏ qua mốc không hỗ trợ. Không thay ý nghĩa chân trời trong lúc đổi hệ thống.
3. Tạo manifest mô hình từ checkpoint tin cậy. So với Predictor hiện tại về SHA-256, thứ tự cảm biến, 12 mốc lịch sử và 12 chân trời. G06/G07 chỉ bỏ nạp trọng số sau khi thử sai manifest, sai ID và sai checksum đều bị từ chối.
4. G06 ráp đủ phiên trong vùng chờ rồi công bố MySQL. G07 ghi ORC và manifest bất biến, lưu yêu cầu đăng ký Hive bền vững. Chỉ tạo _FORECAST_READY sau khi xác minh Hive. M17 theo dõi riêng trạng thái phục vụ, lưu tệp và đăng ký. Thử dừng ở phần 26/27, trước và sau giao dịch công bố.
5. Giữ dự báo M10 theo giờ trong thời gian tương thích. Chỉ tái sử dụng khi tensor, mặt nạ, thứ tự ID, mốc thời gian, phiên bản tiền xử lý và mô hình đều khớp. Các lượt lịch sử chưa đủ 12 mốc nhưng V1 từng cung cấp cần đường chạy riêng nếu vẫn có người dùng.

**Đạt khi** đúng 53.268 cặp ID–chân trời duy nhất mỗi phiên đầy đủ, giá trị trùng khi cùng đầu vào và môi trường xác định, có giải thích cho mọi sai khác ID do nguồn. G06 hoạt động khi G07 chờ Hive. **Quay lại** bằng cách dùng phiên V1 đã xác minh, giữ hàng đợi G07 và ánh xạ ID cũ.

### P5 · Thay đường Batch và bảo toàn báo cáo — 5 đến 8 ngày

1. G08 đọc W2 theo lịch với group riêng. Lưu phần chờ và offset theo partition, gom tối đa bốn mốc mỗi giờ UTC, kiểm tra mốc vắng rồi ghi staging, xác minh ORC và công bố biên nhận. Quản lý mốc chưa đủ theo hạn riêng. Không phát _READY vào đường dẫn Oozie cũ.
2. M05 ghép snapshot có hiệu lực, kiểm tra số dòng, khóa, cờ, độ phủ và Hive. Chỉ sau khi đạt mới công bố _CLEAN_READY. Dùng khóa giờ UTC có liên kết giờ Madrid để không nhập nhằng ngày đổi giờ. Phân biệt giờ đã lưu, giờ đạt chất lượng, giờ chờ và giờ cách ly.
3. M08 hỗ trợ cả biên nhận G01 cũ và G08 mới. Bản mới liên kết stream, phạm vi UTC, digest Raw, tập ID, snapshot, phiên bản W2, độ phủ và checksum. Không giả lập _G01_OWNER cho nguồn G08. Tính độc lập từ Raw cho bộ nghiệm thu và mọi giờ có chênh lệch.
4. Chuyển từng đầu ra Pig sang Hive SQL, gồm biến động, mức giao thông, tín hiệu ùn tắc và tổng theo nguồn. So toàn bộ khóa, NULL, số đo gốc, nội suy, khôi phục và tổng ngày, kể cả giờ đến sai thứ tự. Giữ dữ liệu cũ để truy vấn lại.
5. M07 mới tách M10 khỏi đường bắt buộc của M06. M09 chỉ điền 2 chỉ số của 24 ID đủ điều kiện. Khi tắt, lỗi hoặc hết hạn, dùng Clean và lưu lý do. Không tự động đưa bản khôi phục vào M10.
6. Viết sổ chạy M07 theo luồng, giờ, phiên bản và thế hệ với khóa chống trùng. Timer đánh thức tiến trình quét lô còn thiếu. Thử lịch bị lỡ, mất worker, hai lần kích hoạt cùng giờ, lỗi con, retry và công bố dở. Oozie tiếp tục phục vụ V1 ở vùng riêng cho đến P8.

**Đạt khi** kết quả theo giờ và ngày tương đương trên nguồn chuẩn, cả bốn chế độ M09 đạt, không có xuất bản lặp khi chạy lại. **Quay lại** bằng cách giữ đường G01 → M02 → Flume → Oozie của V1 hoạt động và ngừng cấp việc mới cho G08/M07 V2. Cách ly kết quả dở, không ghi đè phân vùng cũ.

### P6 · Diễn tập chuyển thật và quay lại — 2 đến 4 ngày

1. Chạy đủ ma trận ở mục 6 trên luồng thử, dùng T06-A, B và C thay lượt 24 giờ ở 1× trên laptop. So đồng thời cả tải hệ thống cũ. Giữ đủ 4.439 cảm biến đầu vào của G05. Tránh nạp nhanh nhiều bài cùng lúc. Tách kho, giới hạn tài nguyên, kiểm tra PID, bản công bố và vị trí Kafka trước và sau từng bài.
2. Dựng điểm truy cập ổn định trỏ V1 trước, thử chuyển V2 rồi trả V1 trong khi liên tục gửi yêu cầu. Có thể dùng cổng định tuyến sẵn có hoặc một bộ chuyển tiếp HTTP cục bộ tối giản. Duy trì kết nối đang phục vụ đến khi hoàn tất.
3. **Giới hạn cổng 8767.** M11 cũ đang tự bind cổng theo cấu hình. Nếu máy thật chưa có lớp định tuyến phía trước, giữ nguyên tiến trình 8767. Mở địa chỉ chuyển tiếp khác, cho người dùng thử đi qua đó, giữ 8767 trả dữ liệu V1 cho khách cũ. Không thể đảm bảo ngay lần đầu thay tiến trình giữ đúng cổng không có khoảng hở. Nếu bắt buộc giữ nguyên URL và không được gián đoạn, hoãn thay tiến trình đó cho tới khi có đường chuyển đã diễn tập thành công.
4. Diễn tập quay lại có dữ liệu phát sinh sau điểm chuyển. Nếu V1 chậm hơn V2 hoặc thiếu phiên đã công bố, giữ phiên nhất quán cuối và bù phần thiếu, không chuyển người dùng về dữ liệu cũ hơn. Kiểm tra tra cứu forecast_id của cả hai phiên bản.

**Đạt khi** quá trình chuyển thử và quay lại không có lỗi truy cập do chuyển tuyến, không lùi mốc, không bỏ phút hay cộng trùng. Đo thời gian phục hồi thực tế. Nếu không đạt, giữ V1 làm nguồn chính và sửa cơ chế chuyển.

### P7 · Chuyển quyền công bố theo từng chức năng — 2 đến 4 ngày công

Chỉ chuyển **một chức năng trên một luồng tại một thời điểm**. Khi không có nhiều luồng, thử với nhóm người đọc trước rồi chuyển nguyên luồng. Không phân phối ngẫu nhiên hai phiên bản trong một phiên Dashboard.

Trên bản sao, chạy W1 trong một phiên 60 phút ở 1× sau khi nạp 60 phút nền. Đối chiếu riêng bảy lần bàn giao và bảy lần quay lui bằng sổ phát lại p7x, kiểm tra bốn lần G06 liên tiếp theo thời gian sự kiện, G07, Batch/M08, M03, G01 và M07. Kiểm tra lại 24 giờ dữ liệu qua ngày, kết quả nhận muộn, 4 biên nhận lịch và 5 ID đã lưu. W1 và phần phát lại là hai bằng chứng độc lập. Không chạy tiếp trình chờ qua đêm trên laptop. Nếu mã xử lý hay dữ liệu đầu vào của bằng chứng cũ thay đổi, phải phát lại phần bị ảnh hưởng.

| Thứ tự | Mốc chuyển và dữ liệu cần sẵn sàng | Theo dõi trước bước tiếp theo | Đường quay lại |
|---|---|---|---|
| 1. M11 đọc thống kê | Đầu phút UTC sau khi đã khớp W1 đủ 60 phút, tổng ngày và dữ liệu mới nhất | Ít nhất 60 phút tiếp theo, gồm một lần qua biên giờ | Đổi bộ đọc W1 về SQLite V1 nếu đã bắt kịp |
| 2. Dự báo G06 | Sau khi cả hai bên xác minh cùng mốc W3 và đầy đủ khóa. Giữ ánh xạ lịch sử | Ít nhất bốn lượt liên tiếp và một lần truy vấn lại phiên cũ | Dùng phiên V1 tương đương, bảo toàn các ID V2 đã công bố |
| 3. Lưu dự báo G07 | Từ forecast_id đã ghi nhận trong sổ chuyển. Chỉ một danh mục bản lưu được chỉ định là chính | Qua ít nhất một chu kỳ đăng ký Hive và một lần thử thực hiện lại | Trỏ danh mục về bản lưu cũ, đối soát các phiên chỉ có ở V2 |
| 4. Batch và đối soát M08 | Đầu giờ UTC đã thống nhất. Chuyển cả nguồn đối chiếu và báo cáo, ghép đủ giờ thuộc ngày Madrid | Bản sao phát lại đủ 24 giờ dữ liệu gồm qua ngày, thử giờ đến muộn và khôi phục. Khi chuyển thật theo dõi đủ 24 giờ thực | Trỏ bản báo cáo về V1, bù các giờ chưa bàn giao và giữ riêng phiên sửa đổi |
| 5. M03, G01 và M07 | Snapshot ở biên có hiệu lực, ranh giới Raw theo từng partition, giờ xử lý theo sổ chạy | Qua một chu kỳ đầy đủ, xác minh không mất offset, marker hay lịch | Tiếp tục cơ chế V1 ở vùng cũ, đọc bù từ vị trí đã xác minh |

Trong thời gian theo dõi, giữ V1 cập nhật ở vùng riêng. Không cho hai bộ điều phối ghi cùng đích. Nếu V2 đã đưa ra kết quả sửa đổi mà V1 không biểu diễn được, đóng băng riêng đường công bố bị ảnh hưởng, giữ bản đã xác minh và sửa tiếp trên V2. Không hoàn tác bằng cách xóa lịch sử.

### P8 · Theo dõi, tinh giản và tối ưu lần lượt — 2 đến 4 ngày công

**21/12/2026 · [Nghiệm thu P0-R1](tests/p8_disk_audit/P0_R1.md)** — GO-MO-P0 đạt P6_other 7/7 và P8 rút gọn 8/8 khi chọn P0-R1. Giữ P0 gốc. Chuyển vận hành và gỡ V1 vẫn HOLD.

**21/12/2026 · Đã đối chiếu 42 khối V1.** [Phân loại chênh lệch và nghiệp vụ](tests/p8_disk_audit/README.md) xác nhận 124 bảng SQLite và 21 offset Kafka khớp P0. Phát lại nhật ký ext4 trên metadata tạm giải thích phần sai khác liên quan đến tệp ứng dụng. Chưa xác nhận tác nhân mở đĩa. Giữ P6_other và chuyển chính thức ở HOLD vì ảnh đĩa vật lý đã đổi. Không thay chuẩn P0.

**21/12/2026 · Cập nhật sau đóng gói.** [Gói ngoại tuyến và kiểm kê](lambda2/p8/resident/GOI_DOC_LAP.md) đạt kiểm thử cách ly. [Nghiệm thu tổng thể hiện tại](tests/runtime/lambda2_a18/short-acceptance/1797792985561551600.json) chuyển sang HOLD vì ổ đĩa gốc khác mốc P0. Không dùng kết quả PASS cũ để cho phép chuyển. Giữ nguyên ảnh P0 và VHDX hiện tại, chưa gỡ V1.

**Rà soát P0–P8 ngày 21/12/2026.** Xem [phương án chuyển vận hành và quay lui](lambda2/p8/resident/CHUYEN_VAN_HANH.md) và [biên nhận](tests/runtime/lambda2_a18/p8-handover.json). Đã thử phục hồi hàng đợi, 14 bảng và 8 tổ hợp đọc. Giữ V1 làm chủ. Chưa có mẫu đồng thời mới của 45 vị trí, xác nhận nguồn một phút, kiểm kê đầy đủ bên đọc ngoài hoặc phục hồi độc lập trên máy đích.

**21/12/2026 · GO-MO-P0** [Nghiệm thu lịch sử và chuyển tải HTTP](lambda2/p8/resident/NGHIEM_THU.md) đạt trong phạm vi rút gọn. Dữ liệu lịch sử thật 15 phút đi đến Dashboard và G07. Hai bộ dữ liệu đã đổi qua lại dưới tải. Đã chuyển và quay lui đường đọc dự báo giữa M11 đóng băng và V2 trên cổng riêng. [Biên nhận](tests/runtime/lambda2_a18/p8-history-audit.json) giữ HOLD cho hệ thống chính. Chưa xác nhận nguồn trực tiếp từng phút hoặc chuyển quyền ghi toàn tuyến.

**20/12/2026 · GO-MO-P0** Đã cài [gói thường trực](lambda2/p8/resident/README.md). Đạt khởi động nguội, nạp tệp rút gọn qua Kafka, đổi phiên cùng dữ liệu và [tự phục hồi sau khi khởi động lại Windows](lambda2/p8/resident/NGHIEM_THU.md). Còn kiểm chứng nguồn thật toàn tuyến, đổi sang dữ liệu khác dưới tải và chuyển lưu lượng có phương án quay lui. Giữ V1.

**Kết quả mới nhất ngày 20/12/2026.** [Phiên e2e2](lambda2/p8/e2e/NGHIEM_THU_TU_DONG.md) đạt [nghiệm thu chức năng rút gọn trên bản sao](tests/runtime/lambda2_a18/e2e2/audit.json). M03 nhập trực tiếp từ CSV và M01. G01 lưu Raw, G08 nhận W2, M06 chạy Hive/Tez. Timer M07 chạy bù và phục hồi khi mất worker. M17 theo dõi trực tiếp 24 vị trí G01–G08 đến Dashboard. Có 63 số đo tuổi tồn đọng cần khôi phục từ Kafka. Bài thử riêng sau sửa đạt 72/72. Không cấp quyền chuyển thật hoặc ngừng V1.

**Điều kiện còn mở.** Kiểm kê khách đọc ngoài dự án, đóng gói các thư viện và giao diện còn lấy từ bản đóng băng, triển khai tiến trình và lịch thường trực ở đúng môi trường đã được phê duyệt. Kiểm tra lại các bài bị ảnh hưởng trên đúng phiên bản chuyển, gồm 21 vị trí V1 và 24 vị trí V2. Xác minh đọc bù, khôi phục, bàn giao và quay lui theo P7. Sau chuyển thật áp dụng thời gian theo dõi, điều kiện ngừng từng công cụ và bảo toàn lịch sử bên dưới.

**Mốc trước đó.** [Phiên e2e1](lambda2/p8/e2e/NGHIEM_THU.md) đạt [12/12 bước](tests/runtime/lambda2_a18/e2e1/audit.json) trên GO-MO-P0. Từ 799.020 sự kiện mô phỏng mới, hai nhánh khớp cả ba giờ và Chrome hiển thị đúng dự báo 12 mốc cùng mã G07. Đã sửa bước xác nhận gửi của bộ thử. M17 ở phiên này chỉ là ảnh chụp cục bộ.

**Cập nhật 20/12/2026.** [Diễn tập rút gọn p8s2](lambda2/p8/NGHIEM_THU_RUT_GON.md) đạt 9/9 bước trên GO-MO-P0. [Đợt p8d1](lambda2/p8/NGHIEM_THU_PHU_THUOC.md) xác minh bài M07 cũ chỉ nạp một giờ, loại 22 giờ ngoài phạm vi khỏi yêu cầu chạy bù của bài thử. Bốn tác vụ từng chờ đã quá hạn. Không xóa lịch hay tự tạo marker. Đường đọc V2 đã kiểm tra ba giờ mẫu độc lập với Flume, Sqoop, Pig và Oozie. [Kết quả](tests/runtime/lambda2_a18/p8d1/audit.json) giữ V1 công bố. Giữ bốn công cụ cho các luồng còn phụ thuộc. Tạm giữ cấu hình M13, CPU, RAM và số worker. Chỉ cân nhắc LZ4 sau khi đo thêm độ trễ và khả năng đọc bù. Điều kiện ngừng đường cũ bên dưới vẫn còn hiệu lực.

- Trên laptop, dùng 30 phút quan sát M17 của hai đường đọc trong T06-B, cách mẫu tối đa 60 giây, đủ 45 vị trí, không tồn đọng. Đối chiếu thêm mốc qua ngày T06-A, phục hồi T06-C, quay lui P7 và tải HTTP đơn, đôi. Chỉ kết luận về phạm vi diễn tập. Không giả lập ngày bằng cách đổi đồng hồ hệ thống.
- Sau chuyển thật, theo dõi tối thiểu 7 ngày gồm mốc qua ngày và tải cao trước khi xem xét thu hồi. Đường dự phòng phải tiếp tục đọc hoặc có snapshot và Raw đủ để tái dựng.
- Dừng kích hoạt mới ở đường cũ theo từng khối, chờ tác vụ dở hoàn tất, sao lưu trạng thái, đối chiếu lại và giữ khả năng kích hoạt lại. Chỉ gỡ Flume khi G08 thay đủ chức năng, Sqoop khi M03 đạt, Pig khi Hive đủ đầu ra và Oozie sau cùng khi M07 đã chứng minh chạy bù. Nếu còn tác vụ phụ thuộc, giữ công cụ đó.
- Tối ưu từng biến riêng sau khi kết quả đã ổn định. Lần lượt thử gửi M13 theo lô nhỏ, nén, gộp ORC, giới hạn CPU/RAM, dọn trạng thái theo thời hạn và mở rộng worker. Không dọn dữ liệu thuộc phiên chưa xác minh, hàng đợi gửi lại hoặc bằng chứng chống trùng còn hiệu lực.
- Chưa tăng consumer G02–G04 trước khi hỗ trợ chuyển trạng thái theo partition, kiểm thử rebalance và sửa điều kiện một worker của M00. G05 giữ nguyên trục toàn mạng. Tách HA nhiều máy thành dự án riêng với kiểm thử mất nút và phục hồi.
- Giữ nguyên dữ liệu và phiên lịch sử ngoài phạm vi chuyển. Việc xóa vật lý, hủy kho cũ hoặc gỡ hạ tầng cần một quyết định riêng sau khi kiểm tra phục hồi.

**Đạt khi** không còn người đọc hoặc tác vụ ẩn phụ thuộc đường cũ, có báo cáo trước/sau, trình tự khôi phục đã thử và kế hoạch xử lý mọi sai lệch còn lại.

## 5. Quy trình tại mỗi lần chuyển

1. **Trước mốc T.** Chọn luồng, chức năng và giờ chuyển. Ghi phiên bản cấu hình, nguồn đang phục vụ, offset kế tiếp theo partition, cửa sổ chưa chốt, hàng đợi, bản sao và người chịu trách nhiệm. Xác nhận bên dự phòng còn hoạt động và đã chạy thử thao tác quay lại.
2. **Kiểm tra khả năng đọc bù.** Với backlog B bản ghi, tốc độ xử lý μ và tốc độ đến λ cùng đơn vị bản ghi/giây, thời gian bù ước tính là B/(μ−λ) khi μ > λ. Nếu μ ≤ λ, không tắt nhóm hoặc chuyển tiếp. Xét partition xấu nhất, giới hạn byte, tuổi bản tin chưa đọc và đĩa trống.
3. **Tại T.** So hai phiên ở cùng phạm vi sự kiện, ghim thế hệ và chuyển tham chiếu một lần. V1 chịu trách nhiệm trước T, V2 từ T trở đi. Đối với lượt đến muộn, áp dụng phiên bản hiệu chỉnh vào chủ của khoảng sự kiện, không phân theo giờ nhận. Theo dõi liên tục đường truy cập và tiến độ dữ liệu.
4. **Dừng chuyển ngay** nếu có khoảng mất offset, khóa trùng, sai snapshot hoặc checkpoint, công bố thiếu, lùi mốc, lỗi HTTP do chuyển tuyến, lỡ kỳ dự báo đủ điều kiện hoặc nguy cơ hết vùng đệm. Trường hợp chậm kéo dài, ưu tiên tạm dừng tải thử, phát lại và tác vụ phụ trước.
5. **Quay lại có kiểm soát.** Chặn V2 công bố thêm cho phạm vi lỗi, lưu bằng chứng, kiểm tra V1 đã theo kịp, chuyển con trỏ với số thế hệ mới. Đối chiếu lại từ mốc cuối cùng hai bên khớp. Nếu V1 không thể phục vụ an toàn, giữ bản đã xác minh với cảnh báo dữ liệu cũ và phục hồi phần thiếu. Ghi nhận đây là suy giảm dịch vụ.
6. **Sau chuyển.** Lưu tỷ lệ lỗi, mốc mới nhất, trạng thái từng partition, độ trễ, chênh lệch và quyết định tiếp tục. Không đặt lại offset toàn nhóm, không sao chép offset giữa topic khác nhau và không dùng DB rỗng với offset cũ.

M12 hiện đặt Raw, Clean và Forecast ở 24 giờ, 15m và DLQ ở 72 giờ, còn có giới hạn byte theo partition. Chỉ cho phép tắt khi tổng thời gian tắt, khởi động, đọc bù và dự phòng nhỏ hơn thời gian an toàn còn lại. M17 cần cảnh báo cả khi nhóm đang tắt chủ động.

## 6. Ma trận nghiệm thu

Các ngưỡng thời gian sau đây là **mục tiêu đề xuất**, chưa phải kết quả V2. Khi chưa có thỏa thuận dịch vụ, lấy V1 dưới cùng tải làm mốc so sánh. Nếu V2 chậm hơn V1 ngoài dao động đã đo, giữ đường cũ và điều tra trước khi chuyển.

| Ca thử | Điều kiện đạt | Bằng chứng hoặc bộ thử gốc |
|---|---|---|
| T01 · Hồi quy cùng nguồn | Phát 180 phút mô phỏng ở 45× từ trạng thái rỗng. 799.020 khóa phút, 180 W1, 12 W2, 53.268 khóa W2, 3 giờ mỗi giờ 17.756 dòng, một phiên dự báo trực tiếp 53.268 dòng. Tách ba lượt M10 Batch cũ khỏi số lượt trực tiếp. | [Nghiệm thu 07](tests/NGHIEM_THU_07.md), [kiểm tra V1](tests/check_full_pipeline.py) và bộ đối chiếu V2 cần viết |
| T02 · Phát lại và dữ liệu xấu | Gửi lại 4.439 bản tin. Raw nhận 803.459, tập khóa phút và tổng không tăng. Thử cùng khóa khác nội dung, thiếu một phút, mất cả vùng, mất cả cửa sổ, độ phủ thấp và hai giờ đổi mùa. | [M14](tests/test_m14.py), [M15](tests/test_m15.py), [G01](tests/check_g01_handoff.py) |
| T03 · Phục hồi worker | Ngắt G02 sau giao dịch trước commit, G05 ở 11/12, G06 khi nhận 26/27 phần, G07 sau ghi ORC trước Hive. Không phát kết quả dở, không ghi trùng. Mục tiêu worker trở lại nhận việc trong 60 giây, đo riêng thời gian đọc bù. | [M15](tests/check_m15.py), [M16](tests/check_m16.py), [M17](tests/check_m17.py) |
| T04 · Cô lập lỗi | Mất Hive vẫn có W1 và dự báo. M10 lỗi vẫn có M06. M09 tắt, thành công, lỗi và quá hạn đều cho kết quả đúng. Khi MySQL/HDFS gián đoạn, kiểm tra cảnh báo, giới hạn hàng chờ và đối soát sau mở lại. | [M07](tests/check_m07_coordination.py), [M09](tests/test_p1.py), [đối soát](tests/check_m08_m11.py) |
| T05 · API, demo, lịch sử | Kiểm tra / và /api/status với stream, sensor, forecast_sensor, forecast_stream, forecast_id. Thử ID sai, phiên cũ, dữ liệu HDFS, trạng thái chờ W3, xem trước M13, demo và M17. Gửi yêu cầu liên tục khi chuyển và quay lại. | [M11](M11/test_realtime.py), [cụm](tests/check_stack.py), bổ sung bộ thử chuyển tuyến |
| T06-A · Đủ ngày dữ liệu | Phát nhanh 1.440 phút, mục tiêu 30–45× từ 8 vòng dữ liệu 180 phút. Kiểm tra 6.427.672 bản ghi Raw, 6.392.160 khóa, 96 W2, 85 ID G06, 53.268 điểm mỗi ID, tổng ngày Madrid, checksum, trùng và vị trí từng partition. | Nhật ký từng phút, P95 của 85 lần dự báo, độ trễ từ biên và hai bộ giám sát |
| T06-B · Một giờ ở 1× | Nạp trước 165 phút, đo riêng 3.600 giây liên tục qua biên giờ. Đủ 60 W1, P95 dưới 5 giây. Bốn lần G06 cách nhau 15 phút, từng lần dưới 15 giây. Ghi mọi lô trễ, không ghép khoảng mất quan sát. | Nhật ký thời gian thực, mỗi mẫu trễ dưới 40 giây, M17 đủ 45 vị trí, không có lỗi, cảnh báo hay tồn đọng, cách mẫu tối đa 60 giây |
| T06-C · Phục hồi | Ngắt tiến trình thử trước và sau commit, mở lại từ điểm lưu, thử phát lặp. So từng khóa, checksum, cửa sổ, tổng ngày, vị trí và lịch sử với lượt đối chứng. | Bằng chứng trước và sau sự cố, thời gian mở lại và xử lý bù |
| T07 · Tài nguyên và toàn vẹn | So ba chế độ xem, trực tiếp và dự báo có Batch. Đo thời gian sẵn sàng, RAM đỉnh, CPU, dung lượng, I/O và khóa DB. Tăng tải theo bậc trong môi trường thử. So từng ID, thời gian, cờ và nguồn số đo, không chỉ tổng mạng. | [M06](tests/check_m06_shared.py), [M08](tests/check_m08_shared.py), bổ sung báo cáo tài nguyên và đối chiếu khóa |
| T08 · Quay lại và khởi động lại | Đổi V1 → V2 → V1 khi đang phát. Thử trễ một partition, mất snapshot, lịch giờ bị lỡ, đổi ngày và consumer gần hết hạn. Không mất phiên, không lùi mốc, không ghi trùng hoặc tự động bỏ qua lỗ hổng. | Diễn tập ở vùng tách biệt, lưu sự kiện chuyển và kết quả phục hồi thực tế |

Không chạy các phép ngắt tiến trình hay đổi cấu hình của bộ thử cũ trên luồng thật. Rà soát các đường dẫn, topic và lệnh vận hành của từng bài thử trước khi tái sử dụng. Một số bài thử hiện giả định V1 có đủ Oozie, Pig và SQLite dùng chung.

## 7. Lịch và sản phẩm bàn giao

| Đợt | Công việc | Ngày công dự kiến | Bằng chứng cần có |
|---|---|---:|---|
| A | P0–P1 | 5–8 | Danh mục dịch vụ, snapshot phục hồi được, đo gốc và hai môi trường độc lập |
| B | P2–P3 | 8–12 | Sao chép lịch sử, bộ đọc tương thích, kiểm tra W1 và W2 theo khóa |
| C | P4–P5 | 8–13 | Phiên dự báo đối chiếu được, Batch giờ/ngày, M09, chạy lại và lỗi giả lập |
| D | P6–P7 | 4–8 | Nhật ký diễn tập, quyết định chuyển từng chức năng và lần quay lại đã thử |
| E | P8 | 2–4 | Báo cáo hiệu năng, xác nhận hết phụ thuộc và quy trình phục hồi |

**Tổng ước tính 27–45 ngày công**, cộng thời gian quan sát không trùng được với công việc khác. Chưa tính mở rộng sang nhiều máy. P4 và P5 đều phụ thuộc hợp đồng W2 đã ổn định ở P3. Không cắt bỏ đường cũ để tiết kiệm tài nguyên trong khi còn cần khả năng quay lại.

### Phiếu xác nhận cho mỗi lần chuyển

- [ ] Đã ghi tên luồng, loại kết quả, mốc UTC, thế hệ, bản phát hành, snapshot và mô hình.
- [ ] Đã có bản sao và thử khôi phục. Tất cả điểm đọc nằm trong khoảng còn lưu hoặc có nguồn phục hồi tương đương.
- [ ] Đã kiểm tra bên dự phòng theo kịp, không có lô dở bị bỏ quên và không ai khác ghi cùng đích.
- [ ] So khớp kết quả và kiểm tra độ tươi dữ liệu đạt. Có đủ CPU, RAM và đĩa khi chạy hai bản.
- [ ] Đã thử quay lại trong khi có dữ liệu mới. Có nhật ký HTTP, offset, tình trạng phiên và thời gian phục hồi.
- [ ] Đã ghi quyết định tiếp tục, giữ nguyên hoặc quay lại cùng lý do. Chỉ chuyển chức năng kế tiếp khi qua thời gian theo dõi.

Lưu hồ sơ từng lần thử dưới thư mục riêng theo mã đợt và giai đoạn. Chỉ lưu cấu hình đã che thông tin nhạy cảm, checksum, báo cáo chênh lệch và nhật ký cần thiết. Không đưa bản sao DB, dữ liệu cảm biến gốc hoặc thông tin truy cập vào Git.
