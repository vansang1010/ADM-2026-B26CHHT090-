# ADM 2026 | Lab 1 Spark local

## Lab 1 — kết quả và cách chạy

Đã chạy trên Windows 10 Pro 64-bit với Python 3.11.9, Temurin JDK 17.0.21 và PySpark 3.5.10. Spark `local[2]` tạo 10.000 dòng thành 5 nhóm × 2.000 hoặc 10 nhóm × 1.000. Khảo sát `data/raw/hour.csv` bằng Spark cho 17.544 dòng, 17 cột. Đây là dữ liệu **mô phỏng**, không phải quan sát thực. Xem [nguồn dữ liệu](data/PROVENANCE.md) và [báo cáo Lab 1](reports/lab1/ADM_B26CHHT090_Lab01.pdf).

Trên Windows, nếu dự án nằm trong đường dẫn có dấu hoặc khoảng trắng, mở PowerShell tại thư mục gốc và chạy `scripts/run_lab1.ps1`. Script ánh xạ tạm thư mục thành ổ `X:`, đặt JDK 17 cho tiến trình hiện tại, chạy smoke test 5/10 nhóm và khảo sát CSV. Cài phụ thuộc lần đầu:

```powershell
& 'C:\Users\Admin\AppData\Local\Programs\Python\Python311\python.exe' -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts\generate_data.py
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_lab1.ps1
```

Đổi đường dẫn Python/JDK trong lệnh và script nếu máy khác. CSV được tạo lại bằng generator, không đưa bản sao CSV lên GitHub vì gói starter không nêu giấy phép phân phối riêng. Các JSON và log thực thi nằm trong `reports/lab1/`; `reports/lab1_environment.json` là kết quả 5 nhóm sau khi khôi phục. `scripts/lab1_independent_check.py` kiểm tra CSV độc lập với Spark. Dữ liệu mô phỏng không cho phép suy rộng kết quả thành nhu cầu thuê xe thực.
