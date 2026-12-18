# Dữ liệu đầu vào

Gói starter bao gồm `data/raw/hour.csv` **dữ liệu mô phỏng, được tạo bằng scripts/generate_data.py** (seed=2026, 17.544 quan sát theo giờ trong 2011-2012). Dữ liệu được thiết kế để chạy thực hành ngoại tuyến và có trường tương tự UCI Bike Sharing; không phải dữ liệu khảo sát thực tế.

## Nguồn được chọn cho Lab 1–4

- Nguồn: dữ liệu synthetic đi kèm gói `ADM_Local_Spark_Starter.zip`, sinh bởi `scripts/generate_data.py` với seed 2026.
- Đường dẫn: `data/raw/hour.csv`; 17.544 dòng dữ liệu, 17 cột, giai đoạn 2011–2012.
- Ngày ghi nhận nguồn: 17/12/2026. Ngày tạo tệp gốc trong gói starter không được ghi lại.
- Thay đổi dữ liệu: chưa thay thế, chưa làm sạch và chưa ghi đè tệp gốc.
- Giấy phép: gói starter không ghi giấy phép riêng cho dữ liệu synthetic; không gán giấy phép CC BY 4.0 của UCI cho dữ liệu mô phỏng.
- Giới hạn: dữ liệu này không phải quan sát người dùng thật; mọi thống kê chỉ mô tả bộ mô phỏng.

Muốn thay bằng dữ liệu thật: truy cập https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset, tải file ZIP và chép `hour.csv` vào `data/raw/hour.csv`; giữ nguyên tên, không chạy generate_data.py --force sau đó. Phải ghi nguồn:
Fanaee-T, H. (2013). Bike Sharing [Dataset]. UCI Machine Learning Repository. DOI: 10.24432/C5W894. License: CC BY 4.0.

File `lake/scale_demo` là dữ liệu bản sao, chỉ để test khả năng xử lý chứ không phải 175.440 quan sát độc lập.
