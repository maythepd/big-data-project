# Diễn tập trên WSL ngày 18/12/2026

| Bài | Kết quả và giới hạn |
|---|---|
| [Live](live.log) | 1 và 28 sự kiện. Giữ query ID, batch 1 → 2, offset tăng 28, 0 document trong lúc dừng Spark. Sau phục hồi hiện 46,4 µg/m³ lúc 23h VN. [Trạng thái](live-status.log). |
| [Tải](load.log) | 80 người dùng, 85 giây, 1.574 request, 0 lỗi. Validator tăng 1 → 2 trong log, 3 trước lượt sau. 125.734 = 125.569 hợp lệ + 165 DLQ, lag 0. [Trước khi chạy](load-status.log). |
| [Dừng worker](worker.log) | 24 người dùng, 110 giây, [7/1.908 request](worker-requests.log) timeout. Mã thoát 1 là kết quả có lỗi. Khi worker NotReady, offset đầu vào tăng 25.862. Kafka ghi nhận 140.656 = 140.427 hợp lệ + 229 DLQ, lag 0. [Đã phục hồi](recovered.log). |

Các lần chạy dùng workload và khoảng thời gian khác nhau. Không quy đổi số request thành số event. Một request của SensorFleet gửi 100 số đo. Timeout phía producer chưa xác định được trạng thái từng bản ghi. Tổng offset chỉ đối chiếu những gì Kafka ghi nhận. Các pod dùng chung một máy vật lý.

Sau khi chuyển từ bài tải về Live, [Chromium gửi một sự kiện](live-browser.png) và nhận xác nhận trên giao diện. [Checkpoint](browser-checkpoint.log) giữ query ID, batch 2 → 3 và tổng offset 29 → 30.

[Khởi động lại toàn cụm](restart.log) đã đạt 3/3 broker Ready, giữ query ID, batch 3 → 4, tổng offset 30 → 31. Mongo trả đúng PM2.5 23,4 µg/m³ lúc 09h VN ngày 17/12/2026.
