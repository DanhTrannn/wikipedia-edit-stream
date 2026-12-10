# Vận hành và xử lý sự cố

Xem [cài đặt](setup.md) để khởi chạy stack và [recovery](recovery.md) khi cần dừng job có lưu state hoặc tính lại KPI.

## 1. Kiểm tra nhanh

```sh
make ps
make jobs
docker compose logs --tail=80 taskmanager clickhouse
```

Kiểm tra Kafka và ClickHouse healthy, TaskManager đã đăng ký và đúng Job ID đang `RUNNING`. Khi có lỗi, xem **Exceptions** của job trên Flink UI. Với nguồn Wikimedia, dùng log của lần chạy `make live-smoke` hoặc log service liên tục.

```sh
docker compose --profile producer-service logs --tail=80 producer-service
```

<a id="kiem-tra-flink"></a>

## 2. Đọc trạng thái qua Flink REST

Lấy Job ID từ Flink UI hoặc `make jobs` và gán vào `JOB_ID` trước khi chạy lệnh dưới đây.

```sh
python3 scripts/flink_status.py \
  --url "http://127.0.0.1:${FLINK_UI_PORT:-8081}" \
  --job-id "$JOB_ID"
```

Lệnh lấy hai mẫu cách nhau 5 giây. Kết quả gồm trạng thái job, năm counter theo subtask attempt, số dòng nguồn phát, backlog Kafka nếu Flink báo, watermark, số restart và checkpoint gần nhất đã hoàn tất hoặc được khôi phục. Metric thiếu hiển thị `null`. Khi attempt đổi hoặc counter reset giữa hai mẫu, cần quan sát lại trước khi kết luận có tiến triển.

| Quan sát | Cách đọc |
| --- | --- |
| `job_stopped` | Job đã dừng. Xem `job_state` và **Exceptions** nếu job thất bại. |
| `kafka_backlog_without_source_progress` | Flink báo Kafka còn bản tin chờ nhưng số dòng nguồn phát đứng yên trong khoảng lấy mẫu. Kiểm tra source task và đường ghi phía sau. |
| `waiting_for_input_no_observed_kafka_backlog` | Job đang chạy, output nguồn đứng yên và Flink không thấy backlog. Nguồn có thể đang thưa. |
| `no_source_progress_backlog_unknown` | Output đứng yên và thiếu metric backlog. Kiểm tra thêm Kafka và producer. |
| `input_advancing_without_watermark` | Nguồn đang phát dòng. Kiểm tra timestamp và các counter lọc để biết có event đủ mới cho watermark tiến hay chưa. |
| `watermark_advancing` | Watermark đang tiến giữa hai mẫu. Đối chiếu mốc đó với cuối phút cần kiểm. |

<a id="doi-soat-clickhouse"></a>

## 3. Đối soát bằng ClickHouse

Log `Kafka ACK` xác nhận bản tin đã tới Kafka. Để kiểm tra tiếp, dùng `event_id` trong log truy vấn bảng chi tiết. Ví dụ dưới đây dùng A từ [ca đối soát](data.md#4-doi-soat-mot-phut).

```sh
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT event_id, event_time FROM smoke.wiki_events FINAL WHERE event_id = 'A'"
```

So sánh Grafana và bảng KPI trong cùng khoảng UTC. Ảnh dashboard có một điểm `10:00 UTC` ngày 02/01/2020 với giá trị `3`.

```sh
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT window_start, edit_count FROM smoke.wiki_metrics_1m FINAL
   WHERE wiki = 'viwiki' AND window_start = '2020-01-02 10:00:00'"
```

## 4. Xử lý sự cố

| Hiện tượng | Kiểm tra tiếp |
| --- | --- |
| Producer ACK nhưng ClickHouse chưa có ID | So topic producer với topic của job. Kiểm tra source task, backlog Kafka và lỗi ClickHouse trong **Exceptions**. |
| Có dòng chi tiết, chưa có KPI của phút | So event time với phút UTC và xem watermark đã qua cuối cửa sổ chưa. Nguồn thưa có thể để phút cuối mở. |
| SQL có KPI, Grafana trống | Kiểm tra khoảng UTC đang chọn, data source ClickHouse và tài khoản `grafana_reader`. Khi dùng volume cũ, dùng lại password đã cấp hoặc đổi theo [hướng dẫn setup](setup.md#3-mo-grafana). |
| ClickHouse unhealthy | Kiểm tra log init, hai bảng đích và password `flink_writer`. Init script chạy trên volume mới. Volume đã có cần cập nhật schema hoặc quyền qua phiên quản trị local. |
| Producer báo cursor hỏng hoặc sai stream/topic | Kiểm tra volume `producer-cursor`. Dùng đúng project, stream và topic của cursor. Nếu cần đổi topic, chọn project riêng để bắt đầu với cursor riêng. |

## 5. Dừng stack và giữ dữ liệu

```sh
docker compose --project-name "${COMPOSE_PROJECT_NAME:?Set the project name}" \
  --profile grafana --profile producer-service down
```

Lệnh trên dừng và gỡ container của project, đồng thời giữ named volumes. Khi cần tiếp tục đúng state và offset của job, tạo savepoint trước khi dừng stack. Danh sách volume nằm trong [kiến trúc](architecture.md#quyen-va-trien-khai).
