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

## Lab 2 — CSV, Bronze Parquet, SQL và streaming

Môi trường đã chạy: Windows 10 Pro 64-bit, Python 3.11.9, Temurin JDK 17, PySpark 3.5.10 và Matplotlib 3.11.2; Spark `local[2]`. Cài phụ thuộc bằng `requirements.txt` như trên, tạo CSV bằng `scripts/generate_data.py` khi chưa có tệp, rồi chạy tại thư mục gốc:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_lab2.ps1 -Task preflight
.\.venv\Scripts\python.exe -m unittest discover -s tests -p test_lab2_unit.py -v
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_lab2.ps1 -Task integration
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_lab2.ps1 -Task batch -Scale 10
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_lab2.ps1 -Task batch -Scale 15
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_lab2.ps1 -Task query
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_lab2.ps1 -Task stream -MaxFilesPerTrigger 1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_lab2.ps1 -Task stream -MaxFilesPerTrigger 2
.\.venv\Scripts\python.exe scripts\lab2_compare.py
.\.venv\Scripts\python.exe scripts\generate_lab2_report.py
```

Script PowerShell ánh xạ thư mục dự án thành `X:` để Spark làm việc với đường dẫn có dấu. Chạy các bước theo thứ tự trên; mỗi kịch bản streaming làm mới thư mục demo của riêng nó. HTML của báo cáo được tạo từ JSON đã đối chiếu; bản PDF và minh chứng nằm ở `reports/lab2/`.

Để xuất lại PDF trên máy Windows có Chrome tại đường dẫn dưới đây, sau khi chạy các bước trên:

```powershell
& 'C:\Program Files (x86)\Google\Chrome\Application\chrome.exe' --headless=new --disable-gpu --no-first-run --disable-extensions --user-data-dir='X:\reports\lab2\chrome_pdf_profile' --no-pdf-header-footer --print-to-pdf='X:\reports\lab2\ADM_B26CHHT090_Lab02.pdf' 'file:///X:/reports/lab2/ADM_B26CHHT090_Lab02.html'
.\.venv\Scripts\python.exe scripts\lab2_report_check.py
```

Nếu Chrome nằm ở vị trí khác, thay đường dẫn executable. `report_check.json` ghi số trang và các tiêu chí kiểm tra; `chrome_pdf_profile` chỉ là thư mục tạm, không đưa vào Git.

Nguồn Lab 2 là `data/raw/hour.csv` **synthetic** từ generator seed 2026, chưa có giấy phép phân phối riêng trong starter. Xem `data/PROVENANCE.md`; UCI Bike Sharing (Fanaee-T, 2013, DOI 10.24432/C5W894) chỉ là nguồn tham khảo schema, không phải tệp đang chạy. Kết quả: CSV = Bronze = 17.544 dòng; truy vấn theo giờ có AVG(cnt) lớn nhất tại giờ 17 (250,81 lượt/giờ); hai cấu hình stream đều nhận đủ 120 event từ 4 file JSON; bản sao 10×/15× có 175.440/263.160 dòng. Bản sao không tạo quan sát độc lập và máy local không đại diện cho hiệu năng cluster.

Mã starter cung cấp generator, `scripts/common.py` và các ví dụ Lab 2 ban đầu. Phần triển khai Lab 2 tham số hóa batch/stream, bổ sung SQL theo giờ, biểu đồ, đối chiếu độc lập, kiểm thử và báo cáo. Các file Parquet, checkpoint và `.venv` chỉ nằm local; repo lưu mã và minh chứng nhỏ để người chấm chạy lại.
