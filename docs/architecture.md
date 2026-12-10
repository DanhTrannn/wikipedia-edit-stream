# Kiến trúc hệ thống

Xem [hợp đồng dữ liệu và KPI](data.md), [cách khởi chạy](setup.md) và [kiểm tra vận hành](operations.md).

## 1. Phạm vi

Đồ án quan sát lượt sửa bài trên Wikipedia tiếng Việt và tính số lượt theo từng phút UTC đã chốt. Bản tin đủ điều kiện có `wiki = 'viwiki'`, `namespace = 0` và `type = 'edit'`. Kết quả phản ánh các lượt sửa pipeline đã quan sát được từ nguồn.

Stack chạy local bằng Docker Compose. Topic do `make submit` tạo có một partition, và job Flink mặc định chạy với parallelism 1.

## 2. Thành phần

| Thành phần | Trách nhiệm | Cấu hình hoặc mã nguồn |
| --- | --- | --- |
| Python producer | Đọc Wikimedia EventStreams qua SSE, lọc bản tin và đợi Kafka ACK khi gửi một bản tin hợp lệ. Chế độ liên tục lưu cursor trong volume. | [Producer](../producer/producer.py) |
| Kafka | Giữ bản tin theo topic và offset. Job thường đọc từ offset sớm nhất còn giữ khi nộp mới. | [Docker Compose](../compose.yaml) |
| Flink Session | JobManager điều phối và cung cấp UI/REST. TaskManager chạy các operator PyFlink. Có thể nộp lại job Python mà vẫn dùng cụm Flink hiện tại. | [Job](../pyflink-job/wiki_edits.py) |
| ClickHouse | Nhận từng dòng qua HTTP. Bảng chi tiết giữ các lượt hợp lệ, còn bảng KPI giữ số đếm phút đã chốt. | [Schema](../clickhouse/init/003-m1.sql) |
| Grafana | Đọc `wiki_metrics_1m FINAL` để vẽ theo phút, tính tổng trong khoảng chọn, tìm phút cao điểm và phút chốt gần nhất. | [Dashboard](../grafana/dashboards/wiki-edits.json) |

## 3. Luồng xử lý theo thời gian sự kiện

```mermaid
flowchart LR
    Source["Wikimedia SSE"] --> Producer["Lọc và chuẩn hóa"]
    Producer --> Kafka --> Validate["Kiểm tra dữ liệu, scope và timestamp tương lai"]
    Validate --> Unique["Loại trùng theo event_id"]
    Unique --> Time["Gán event time và watermark"]
    Time --> Details["wiki_events"]
    Time --> Window["Cửa sổ UTC 1 phút"]
    Window --> KPI["wiki_metrics_1m"] --> Grafana
```

1. **Kiểm tra và lọc.** PyFlink kiểm tra lại hợp đồng Kafka, phạm vi wiki và timestamp. Bản tin hợp lệ về cấu trúc nhưng đi trước đồng hồ TaskManager quá 5 giây bị loại trước bước dedup và tăng `future_events`.
2. **Loại trùng.** State được khóa theo `event_id` và có TTL 24 giờ theo thời gian xử lý. Bản tin lặp lại trong thời gian state còn hiệu lực bị loại trước khi gán watermark.
3. **Gán event time và chia nhánh.** Flink lấy `event_time` trong bản tin và dùng watermark có độ lệch 30 giây so với timestamp lớn nhất đã thấy. Nhánh chi tiết ghi cả lượt hợp lệ đến muộn. Nhánh KPI gom theo wiki và cửa sổ phút UTC.
4. **Chốt cửa sổ.** Khi watermark tới mốc chốt, Flink ghi một số đếm cho phút đó. `allowed_lateness=0` giữ nguyên kết quả của cửa sổ nếu sau đó có lượt đến muộn. Lượt này tăng bộ đếm `late_events`.

Trong [ca đối soát](data.md#4-doi-soat-mot-phut), W có timestamp `10:01:40 UTC` nên đẩy watermark qua cuối phút `10:00`. Nếu nguồn đứng yên, đồng hồ tiếp tục chạy nhưng event time chưa có mốc mới để đẩy watermark. Dashboard hiển thị kết quả theo những phút có dòng KPI đã chốt.

<a id="quyen-va-trien-khai"></a>

## 4. Quyền và triển khai

| Tài khoản hoặc tài nguyên | Phạm vi sử dụng |
| --- | --- |
| `flink_writer` | TaskManager dùng để ghi vào các bảng đích. Password được cấp qua Compose secret và đọc khi writer khởi tạo. |
| `grafana_reader` | Tài khoản chỉ đọc bảng KPI trong ClickHouse. Tài khoản admin của Grafana dùng để đăng nhập giao diện. |
| `smoke_admin` | Tài khoản cục bộ trong ClickHouse để đối soát SQL. |
| Named volumes | `kafka-data` giữ topic, `clickhouse-data` giữ dữ liệu và tài khoản, `flink-checkpoints` giữ state, `producer-cursor` giữ cursor của service SSE. |

Kafka và ClickHouse dùng mạng Compose. Flink UI và Grafana bind trên loopback của máy chạy. Dùng các Compose project riêng cho dữ liệu thật và ca thử tổng hợp để giữ dữ liệu độc lập. [Thiết lập local](setup.md)

## 5. Giới hạn vận hành

- **Khôi phục job.** Checkpoint 5 giây của Flink lưu state và offset Kafka. ClickHouse ghi qua HTTP bên ngoài giao dịch checkpoint. Sau khi mất phản hồi từ server, retry có thể tạo thêm dòng vật lý cho cùng khóa. [Recovery và replay](recovery.md)
- **Ghi ClickHouse.** Writer có tối đa tám lần gửi cho một dòng khi gặp lỗi kết nối hoặc HTTP tạm thời. Lỗi bị từ chối trả về status HTTP và mã ClickHouse nếu server cung cấp.
- **Nối lại SSE.** Cursor SSE đánh dấu vị trí đọc nguồn, còn `event_id` xác định lượt sửa. Service lưu cursor sau Kafka ACK của lượt hợp lệ hoặc sau khi lọc một frame có cursor hợp lệ. Khả năng đọc lại phụ thuộc cursor đã lưu và dữ liệu nguồn còn giữ.
