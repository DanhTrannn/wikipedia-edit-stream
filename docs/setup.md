# Cài đặt và khởi chạy

Chạy các lệnh từ thư mục gốc. Xem [kiến trúc](architecture.md) để biết vai trò từng service và [vận hành](operations.md) để kiểm tra stack sau khi khởi động.

## 1. Chuẩn bị môi trường

Máy chạy cần Docker Engine với Docker Compose, GNU Make và Python 3. Lần đầu Docker tải image, cài PyFlink và cài plugin ClickHouse cho Grafana. Java nằm trong image Flink.

```sh
export COMPOSE_PROJECT_NAME=wiki-local
export KAFKA_TOPIC=wiki-live
```

| Biến | Mặc định hoặc cách đặt | Dùng cho |
| --- | --- | --- |
| `COMPOSE_PROJECT_NAME` | Tên thư mục repo nếu để trống | Nhóm container, network và volumes. Tách project khi chạy nguồn thật và ca thử tổng hợp. |
| `CLICKHOUSE_PASSWORD` | Chuỗi 64 ký tự hex viết thường | Password của `flink_writer`. `make up` chỉ sinh vào `.env` khi biến và file đều chưa có. |
| `FLINK_UI_PORT` | `8081` | Cổng Flink UI/REST trên loopback. |
| `GRAFANA_UI_PORT` | `3000` | Cổng Grafana trên loopback. |
| `GRAFANA_CLICKHOUSE_PASSWORD` | Chuỗi 64 ký tự hex viết thường | Password của data source `grafana_reader`. |
| `GRAFANA_ADMIN_PASSWORD` | Set khi khởi tạo Grafana | Password của tài khoản `admin` để đăng nhập giao diện. |
| `KAFKA_TOPIC` | `wiki-events` ở producer | Topic producer gửi vào. Dùng cùng giá trị cho `make submit TOPIC=...`. |
| `WIKIMEDIA_CONTACT` | Email hoặc URL liên hệ do người vận hành quản lý | User-Agent khi chạy producer Wikimedia. |

Khi dùng lại volume, giữ đúng project và password đã cấp. Giữ `.env` và các secret tại máy chạy.

## 2. Chạy Kafka, Flink và ClickHouse

```sh
make up
make ps
```

`make up` build image Flink dùng chung cho JobManager và TaskManager. ClickHouse chỉ báo healthy sau khi đọc được hai bảng đích và xác thực được hai lệnh ghi rỗng bằng tài khoản writer. Mở <http://127.0.0.1:8081> hoặc cổng `FLINK_UI_PORT` đã đặt, rồi kiểm tra TaskManager đã đăng ký và còn slot.

```sh
make submit TOPIC="$KAFKA_TOPIC"
make jobs
```

Chờ job `wikipedia-edit-stream-m1-<topic>` có trạng thái `RUNNING`. Với job thử nghiệm cần tắt checkpoint, truyền `CHECKPOINT=0` lúc nộp.

<a id="3-mo-grafana"></a>

## 3. Mở Grafana

Chỉ sinh hai password dưới đây khi khởi tạo một project mới. Lưu chúng để dùng lại cùng project.

```sh
export GRAFANA_CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export GRAFANA_ADMIN_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
make grafana-up
```

Mở <http://127.0.0.1:3000> hoặc cổng `GRAFANA_UI_PORT` đã đặt. Đăng nhập bằng `admin` và mở **Vietnamese Wikipedia article edits**. Chọn khoảng UTC đã có KPI. Ảnh minh chứng dùng khoảng `2020-01-02 09:59–10:02 UTC`. [Dashboard](../README.md#dashboard)

Trên volume ClickHouse cũ, `make grafana-up` xác thực password hiện có bằng truy vấn đọc với `grafana_reader`. Khi cần đổi, cập nhật tài khoản trong ClickHouse từ phiên quản trị local rồi chạy `make grafana-up` với password mới. Đổi password admin trong Grafana qua phần quản trị của chính Grafana.

## 4. Nạp dữ liệu Wikimedia

Đặt contact do bạn quản lý sau khi đã nộp job cho `KAFKA_TOPIC`.

```sh
export WIKIMEDIA_CONTACT='operations@example.org'
make live-smoke
```

Smoke run có giới hạn 120 giây, cộng thời gian đọc socket hoặc chờ ACK đang diễn ra. Log `Kafka ACK` cho biết Kafka đã nhận bản tin. Nếu hết lượt chạy mà chưa có ACK, kiểm tra log kết nối và khả năng nguồn chưa có lượt phù hợp. [Kiểm tra dữ liệu đầu ra](operations.md#doi-soat-clickhouse)

Để chạy liên tục, bật profile riêng trong cùng project và cùng topic.

```sh
docker compose --profile producer-service up -d --build producer-service
```

Service ghi cursor vào volume `producer-cursor`. Khi dùng lại volume, giữ nguyên topic và stream tương ứng với cursor đã lưu.
