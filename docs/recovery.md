# Khôi phục và replay

Các lệnh dùng project đã chọn trong [hướng dẫn cài đặt](setup.md). Lấy Job ID từ Flink UI hoặc `make jobs`.

## 1. Chọn cách xử lý

| Mục đích | Cách dùng |
| --- | --- |
| Tiếp tục một job đang chạy sau lỗi TaskManager | Để job phục hồi từ checkpoint. Xem Job ID, lần khôi phục và source attempt trong Flink REST. |
| Chủ động dừng rồi tiếp tục từ state và offset cũ | Dùng `make savepoint-stop` và nộp job lại với `SAVEPOINT=...` trên cùng topic. |
| Tính lại KPI từ Kafka | Chạy job replay vào database riêng, so kết quả theo khóa và công bố đúng khoảng đã duyệt. |

Job thường bật checkpoint mỗi 5 giây, chế độ checkpoint `EXACTLY_ONCE`, lưu trong volume tại `/opt/flink/checkpoints` và thử restart tối đa ba lần. Có thể dùng `CHECKPOINT=0` cho ca đối chứng. Checkpoint phục hồi state và Kafka offset của Flink. Lệnh HTTP sang ClickHouse nằm ngoài giao dịch đó, nên một lần retry có thể ghi thêm dòng vật lý cho cùng khóa.

## 2. Bằng chứng restart TaskManager

Ở lần kiểm local, TaskManager được dừng và bật lại sau khi Flink ghi checkpoint với A trong cửa sổ còn mở. `StartedAt` của container thay đổi, Flink khôi phục checkpoint `2` trên cùng Job ID và source attempt tăng từ `0` lên `1`.

![Trang Checkpoints của Flink báo một lần khôi phục, kèm checkpoint 2 và source attempt 0 lên 1](images/flink-restored-checkpoint.png)

Source sau restore báo `numRecordsOut=0` trong ba lần quan sát trước khi có bản tin mới. Gửi lại A làm `duplicate_events` tăng lên `1`, cho thấy state dedup đã phục hồi. Sau khi gửi B, C, W và D đến muộn, truy vấn chi tiết trả A/B/C/D và KPI đã chốt vẫn là `3`. [Ảnh Grafana](../README.md#dashboard)

## 3. Dừng và tiếp tục bằng savepoint

Đặt `JOB_ID` của job đang chạy và `TOPIC` mà job đang đọc. Dừng job để Flink tạo savepoint.

```sh
make savepoint-stop JOB_ID="$JOB_ID"
```

Gán đường dẫn in ra bởi Flink vào `SAVED_PATH`, rồi nộp lại với topic đã lưu.

```sh
make submit TOPIC="$TOPIC" SAVEPOINT="$SAVED_PATH"
make jobs
```

Lệnh dừng giữ cửa sổ còn mở vì nó bỏ qua `--drain`. Ca restore đã kiểm dùng savepoint tạo với bộ operator UID hiện tại. Kiểm tra trạng thái job và checkpoint đã restore bằng [công cụ REST](operations.md#kiem-tra-flink).

## 4. Tính lại và công bố KPI

1. **Giải phóng slot, rồi nộp job replay.** Nếu job live đang chiếm slot của TaskManager, dừng nó bằng savepoint theo phần trên và giữ TaskManager chạy. Dùng topic đã tồn tại và database mới với tiền tố `replay_`. Job đọc từ offset sớm nhất còn giữ đến mốc cuối được lấy khi khởi chạy.

   ```sh
   make submit TOPIC="$TOPIC" REPLAY_DB=replay_review
   make jobs
   ```

2. **Đối chiếu theo wiki và phút UTC.** Đợi replay job báo `FINISHED`. So `main_count` với `replay_count` trong khoảng nửa mở `[start, end)`. Công cụ loại các phút cuối chỉ được chốt khi bounded source kết thúc.

   ```sh
   python3 clickhouse/replay.py compare replay_review \
     --start 2020-01-02T10:00Z --end 2020-01-02T11:00Z
   ```

3. **Công bố kết quả đã duyệt.** Dừng TaskManager của project, giữ JobManager chạy và gán Job ID của lượt replay đã hoàn tất vào `REPLAY_JOB_ID`.

   ```sh
   docker compose stop taskmanager
   python3 clickhouse/replay.py publish replay_review --job-id "$REPLAY_JOB_ID" \
     --start 2020-01-02T10:00Z --end 2020-01-02T11:00Z
   docker compose start taskmanager
   ```

`publish` thay bảng KPI qua `EXCHANGE TABLES`. Các khóa ngoài tập kết quả replay được chọn vẫn giữ số đếm cũ. Bảng trước khi công bố được giữ lại dưới tên in ra bởi lệnh. Khi cần chạy tiếp job live, nộp lại job từ savepoint với topic cũ.
