# Demo một máy với ba node k3d

Cụm `openaq-trio` dùng cổng API 6552 trên loopback và kubeconfig riêng. Mỗi node chạy một broker KRaft. Cả ba cùng phụ thuộc vào một máy WSL. Hai bài dùng chung Kafka, tách topic và consumer group. Đóng form trước khi chuyển chế độ. Không chạy batch Spark, Compose hay cụm khác cùng lúc.

## Trên máy đã chuẩn bị

Từ thư mục gốc bản demo, dùng Bash và Python có thư viện dashboard, PyYAML, pymongo và Streamlit. Kiểm tra `free -h`, `df -h .`, `docker ps` và `k3d cluster list`. Nếu cụm đang dừng, chạy `bash k8s/trio/start.sh`. Đợi ba node Ready, Kafka và 7 topic Ready. Kiểm tra bằng `bash k8s/trio/status.sh`. Sau khi khởi động lại, metrics có thể cần thêm thời gian.

### Bài Live

```bash
bash k8s/trio/deploy.sh live
bash k8s/trio/live.sh
```

Mở http://127.0.0.1:18502. Dashboard lịch sử ở cổng 18934 chỉ hiển thị bản chụp. Dừng phiên lịch sử trước khi mở cụm.

1. Xem sơ đồ Producer → Kafka → Spark → MongoDB. Khi chờ, ứng dụng đọc lại offset, checkpoint và MongoDB mỗi 10 giây. Khi gửi, ứng dụng cập nhật theo từng bước và lấy mẫu offset khoảng 4 giây một lần. Một phép đọc thành công chưa chứng minh sự kiện đã đi hết luồng.
2. Chọn **Now**, giữ 23,4 µg/m³ và bấm **Send through Kafka**. Kiểm tra mã trạm mới, thời điểm đo theo giờ Việt Nam, bản ghi MongoDB và bản đồ. **Send to write** tính từ lúc bắt đầu gọi producer đến thời điểm MongoDB ghi dữ liệu, gồm cả thời gian khởi động producer và phục hồi nếu có. Thời điểm đo là lúc bấm gửi.
3. Chọn **Auto stream** để phát 3–12 số đo của cùng một trạm. Giữ 6 điểm cách nhau 3 giây và bấm **Send through Kafka**. Đường xanh thể hiện các số đo được Kafka xác nhận ở đầu vào. Hình thoi cam đánh dấu giá trị cuối đã đối chiếu trong MongoDB. Tìm vòng cam trên bản đồ và đối chiếu mã trạm. Các trạm mô phỏng cùng tọa độ Hà Nội. **Send to write** tính từ lần gửi cuối của chuỗi. Thời gian thực tế giữa hai lần gửi có thể dài hơn nếu producer khởi động chậm.
4. Chọn **Replay**, giữ ngày hôm qua và chọn cả ba ô. Chờ 28 sự kiện qua luồng. Đối chiếu 0 bản ghi của trạm mới khi Spark dừng, query ID giữ nguyên, offset tăng 28 và số đo cuối 46,4 µg/m³ lúc 23h. Bấm **Download trial JSON** để lưu bằng chứng. Mỗi lần gửi tạo trạm mô phỏng riêng tại Hà Nội.

**Kafka lag** là tổng chênh lệch từng partition giữa offset cuối của `live-valid` sau validator và checkpoint đã commit của Spark. Dấu gạch ngang nghĩa là thiếu dữ liệu hoặc hai lần đọc chưa so sánh được. Chỉ số có thể thay đổi giữa hai lần lấy mẫu. Spark xử lý theo micro-batch mỗi phút, nên một chuỗi có thể trải qua nhiều batch. **Stopped** xuất hiện sau khi pod dừng, **Recovering** kéo dài từ lúc yêu cầu phục hồi đến khi xác nhận commit đủ offset. **Running** lúc chờ dựa trên khả năng đọc checkpoint trong pod. Kiểm tra thêm kết quả ghi MongoDB để xác nhận luồng hoàn tất.

Dùng Ctrl+C để đóng form. Có thể thay lệnh cuối bằng `bash k8s/trio/live.sh check` để chạy Streamlit AppTest tự động cho cả hai trường hợp.

Form gửi schema v2 qua live-in. Một validator riêng kiểm tra cấu trúc và ghi live-valid hoặc live-dlq. Cả null và chuỗi ngày sai trong bộ mẫu đều hợp lệ về cấu trúc, Spark loại chúng khi kiểm tra giá trị. Spark chỉ chạy truy vấn latest và lưu checkpoint trên PVC. MongoDB dùng tài khoản đọc và ghi riêng. Streamlit chạy ngoài cụm trên WSL. Gold, AQI và dự báo lịch sử không được tính trong bài này.

### Bài tải

```bash
bash k8s/trio/deploy.sh load
bash k8s/trio/prepare-load.sh
bash k8s/trio/load.sh
```

Lệnh đầu dừng consumer, validator Live và Mongo demo, giữ PVC. KEDA điều chỉnh 1–6 validator theo lag và CPU. Locust dùng autoscale-in với 12 partition. So sánh chênh lệch offset đầu vào với tổng autoscale-valid và autoscale-dlq. Đối chiếu thêm lỗi Locust, lag và số replica. Tổng khớp chưa chứng minh exactly-once theo khóa.

### Dừng

```bash
k3d cluster stop openaq-trio
```

Giữ các node và PVC để dùng lại. Tránh chạy k8s/demo.sh vì script gốc dành cho Minikube và dùng context hiện hành.

## Dựng lần đầu trên máy mới

Cần Docker, k3d, kubectl, Helm 3, Python, OpenSSL và các thư viện dashboard của repo. Dùng k3s v1.34.5-k3s1, Strimzi 0.45.1, KEDA 2.18.1. Giới hạn Docker cho server 1900 MiB và hai agent 1800 MiB mỗi node. Giới hạn Kafka 768 MiB mỗi broker và heap 256–320 MiB. API và Mongo chỉ chuyển cổng trên loopback. Dữ liệu thử đặt trong namespace openaq.

```bash
export CHART_DIR="$(mktemp -d)"
helm pull oci://quay.io/strimzi-helm/strimzi-kafka-operator --version 0.45.1 -d "$CHART_DIR"
helm pull --repo https://kedacore.github.io/charts keda --version 2.18.1 -d "$CHART_DIR"
docker build -f docker/k8s/Dockerfile -t openaq-app:dev .
docker pull mongo:8.0.4
bash k8s/trio/build.sh
bash k8s/trio/start.sh
bash k8s/trio/operators.sh
bash k8s/trio/deploy.sh kafka
bash k8s/trio/deploy.sh images
```

Chọn một bài ở trên. Dùng bản main 13f3e4f và phần Live local, bổ sung Dockerfile và manifest từ nhánh forecast-autoscale 9c22ace. Xem render.py để đối chiếu các tham số thay đổi so với Minikube.

### Lỗi một worker

Sau khi kết thúc bài tải và xác minh lag bằng 0, chạy `bash k8s/trio/failure.sh`. Script tạo tải 24 người dùng trong 110 giây, dừng agent-1, ghi trạng thái và offset rồi khởi động lại node. Chỉ dùng trên cụm demo riêng. Nếu bị gián đoạn, kiểm tra `k3d node list` và khôi phục bằng `k3d node start k3d-openaq-trio-agent-1` nếu worker đang dừng. Chờ cả ba broker Ready, kiểm tra lại `bash k8s/trio/status.sh` trước khi chuyển chế độ.
