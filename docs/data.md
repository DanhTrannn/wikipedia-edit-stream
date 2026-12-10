# Dữ liệu và KPI

Nguồn định nghĩa nằm trong [producer](../producer/producer.py), [job PyFlink](../pyflink-job/wiki_edits.py), [DDL ClickHouse](../clickhouse/init/003-m1.sql) và [truy vấn Grafana](../grafana/dashboards/wiki-edits.json).

## 1. Nguồn và hợp đồng Kafka

Producer lấy `event_id` từ `meta.id` và đổi `timestamp` của Wikimedia từ Unix giây sang UTC. Chỉ năm trường trong bảng dưới được gửi vào Kafka. Tên bài, danh tính người sửa, IP và bình luận nằm ngoài hợp đồng.

```json
{"event_id":"A","event_time":"2020-01-02T10:00:05Z","wiki":"viwiki","namespace":0,"type":"edit"}
```

| Trường | Quy tắc |
| --- | --- |
| `event_id` | Chuỗi từ 1 đến 128 ký tự thuộc `A–Z`, `a–z`, `0–9`, `_` hoặc `-`. Lượt thiếu ID nguồn bị loại. |
| `event_time` | ISO 8601 có giây và múi giờ `Z` hoặc offset dạng `±HH:MM`. Flink chuyển sang UTC và giữ đến mili giây. Ví dụ `17:00:05.5+07:00` thành `10:00:05.500 UTC`. |
| `wiki` | Chuỗi khác rỗng. KPI lấy `viwiki`. |
| `namespace` | Số nguyên có dấu 32 bit. KPI lấy `0` cho không gian bài viết. |
| `type` | Chuỗi khác rỗng. KPI lấy `edit` cho lượt sửa. |

Bản tin gửi thẳng vào Kafka cũng đi qua các bước kiểm tra này. Parser loại JSON sai, khóa JSON trùng, trường sai kiểu và object có danh sách trường khác hợp đồng.

## 2. Bản tin được tính

| Counter Flink | Khi tăng | Kết quả |
| --- | --- | --- |
| `invalid_events` | JSON hoặc trường dữ liệu sai hợp đồng | Dừng ở bước parse. |
| `filtered_events` | Bản tin đúng hợp đồng nhưng ngoài phạm vi wiki, namespace hoặc type | Dừng trước dedup. |
| `future_events` | Bản tin trong phạm vi đi trước đồng hồ TaskManager quá 5 giây | Dừng trước dedup và watermark. |
| `duplicate_events` | `event_id` đã có trong state còn hiệu lực | Dừng trước khi ghi chi tiết và tính KPI. |
| `late_events` | Lượt hợp lệ và duy nhất đi vào nhánh KPI sau khi cửa sổ đã đóng | Ghi chi tiết. Giữ số đếm đã chốt. |

## 3. Bảng ClickHouse và cách tính KPI

| Bảng | Một dòng biểu diễn | Khóa sắp xếp |
| --- | --- | --- |
| `smoke.wiki_events` | Một lượt hợp lệ trong phạm vi. `event_time` là `DateTime64(3, 'UTC')`. | `(wiki, event_time, event_id)` |
| `smoke.wiki_metrics_1m` | `edit_count` cho phút UTC đã chốt. `window_start` là thời điểm bắt đầu phút. | `(wiki, window_start)` |

Cửa sổ `[10:00:00, 10:01:00)` gồm các lượt từ `10:00:00` đến trước `10:01:00`. Flink đếm các lượt hợp lệ và duy nhất còn kịp vào cửa sổ. Một phút có lượt sửa đã ghi chi tiết vẫn có thể đang mở.

Hai bảng dùng `ReplacingMergeTree`. `FINAL` gộp các dòng đọc được có cùng khóa sắp xếp trong bảng. Dedup của Flink chạy sớm hơn theo `event_id`, vì vậy cần đối chiếu **giá trị đếm** bên cạnh **số dòng** trả về.

Grafana đọc bảng KPI qua `FINAL`. Tổng, phút cao điểm và phút chốt gần nhất đều tính trong khoảng UTC đang chọn. Khi hai phút cùng cao điểm, dashboard chọn phút mới hơn. Khoảng chưa có kết quả đã chốt hiển thị trống.

<a id="4-doi-soat-mot-phut"></a>

## 4. Đối soát một phút

Ảnh dùng bản tin tổng hợp ngày 02/01/2020. Bảng dưới ghi thứ tự đến của từng bản tin.

| Bản tin | Event time UTC | Kết quả |
| --- | --- | --- |
| A, B, C | `10:00:05`, `10:00:20`, `10:00:10` | C đến sai thứ tự khi cửa sổ vẫn mở. Cả ba lượt được tính. |
| A gửi lại | `10:00:05` | Flink loại bản tin trùng ID. |
| W | `10:01:40` | Watermark qua cuối phút `10:00`. KPI phút đó chốt ở `3`, còn W thuộc phút sau. |
| D, gửi sau khi kiểm được KPI `3` | `10:00:50` | D có trong chi tiết. KPI phút `10:00` giữ ở `3`. |

![Trước khi D đến, ClickHouse có A, B, C và Grafana hiển thị KPI 3](images/grafana-before-late-event.png)

Sau khi D đến, truy vấn chi tiết trả A, B, C, D. [Ảnh Grafana sau khi D đến](../README.md#dashboard)
