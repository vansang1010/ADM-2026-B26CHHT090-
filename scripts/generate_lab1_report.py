"""Build the Lab 1 report from measured Spark JSON files."""
import html
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "reports" / "lab1"


def load(name):
    return json.loads((OUT / name).read_text(encoding="utf-8"))


five = load("smoke_5.json")
ten = load("smoke_10.json")
explore = load("exploration.json")
assert (five["rows"], len(five["groups"])) == (10000, 5)
assert (ten["rows"], len(ten["groups"])) == (10000, 10)
assert (explore["rows"], explore["columns"]) == (17544, 17)

description = {row["summary"]: row for row in explore["description"]}
fields = ("temp", "hum", "windspeed", "cnt")
stats = "".join(
    f"<tr><td>{field}</td>" + "".join(
        f"<td>{float(description[key][field]):.4f}</td>" if key != "count"
        else f"<td>{description[key][field]}</td>"
        for key in ("count", "mean", "stddev", "min", "max")
    ) + "</tr>" for field in fields
)
schema = ", ".join(f"{f['name']} ({f['type']})" for f in explore["schema"])
sample = "".join(
    f"<tr><td>{r['instant']}</td><td>{r['dteday']}</td><td>{r['hr']}</td>"
    f"<td>{r['temp']}</td><td>{r['hum']}</td><td>{r['cnt']}</td></tr>"
    for r in explore["sample"]
)
code = (ROOT / "scripts" / "lab1_explore.py").read_text(encoding="utf-8").splitlines()
code_excerpt = "\n".join(code[11:25])

body = f"""<!doctype html><html lang="vi"><head><meta charset="utf-8">
<title>ADM B26CHHT090 Lab01</title><style>
@page {{size:A4;margin:16mm}} body {{font:13pt 'Times New Roman',serif;color:#192331;line-height:1.3}}
h1,h2 {{font-size:13pt;color:#123c66;font-weight:bold;margin-top:15pt}}
table {{border-collapse:collapse;width:100%;font-size:13pt;margin:7pt 0}} th,td {{border:1px solid #aab5bf;padding:4pt;vertical-align:top}}
th {{background:#e7eef5}} code,pre {{font-family:'Times New Roman',serif;font-size:13pt}}
pre {{background:#f1f4f7;padding:7pt;white-space:pre-wrap}} .page {{page-break-before:always}}
.small {{font-size:13pt}} .flow {{background:#e7eef5;padding:10pt;text-align:center;font-weight:bold}}
</style></head><body>
<h1>LAB 01 — Thiết lập Spark local và khảo sát Bike Sharing</h1>
<p><b>Học viên:</b> ĐÀO VĂN SÁNG - B26CHHT090. <b>Học phần:</b> Khai phá dữ liệu nâng cao. <b>Ngày thực hiện:</b> 18/12/2026.</p>
<h2>1. Mục tiêu và quy trình</h2>
<p>Lab 1 xác nhận Spark chạy trên máy cá nhân, làm quen DataFrame và khảo sát cấu trúc dữ liệu Bike Sharing. Các lab tiếp theo lần lượt nạp dữ liệu vào Bronze, làm sạch tại Silver, rồi xây dựng và đánh giá mô hình.</p>
<div class="flow">CSV → Spark / ingestion → Bronze Parquet → Silver / preprocessing → ML, ANN / modeling → metrics</div>
<p class="small"><b>Hình 1.</b> Quy trình logic của bốn lab. Lab 1 dừng ở khảo sát CSV; chưa tạo Bronze, Silver hay mô hình. Trong KDD, ingestion nạp dữ liệu, preprocessing chuẩn bị dữ liệu và modeling xây mô hình.</p>
<h2>2. Môi trường và cách chạy</h2>
<table><tr><th>Thành phần</th><th>Cấu hình đã kiểm tra</th></tr>
<tr><td>Máy</td><td>Acer Aspire E5-575; Windows 10 Pro 64-bit (10.0.19045); 4 luồng logic; RAM 8.45 GB (xấp xỉ 7.87 GiB)</td></tr>
<tr><td>Python / Java</td><td>Python {five['python']}; Temurin JDK 17.0.21</td></tr>
<tr><td>Spark</td><td>PySpark {five['spark_version']}; master {five['master']}; 2 partition cho range 10.000 dòng</td></tr>
<tr><td>Phụ thuộc</td><td>requirements.txt; môi trường ảo .venv, không đưa lên Git</td></tr></table>
<p><b>Bảng 1.</b> Cấu hình thực tế. Không đo riêng tổng thời gian cài đặt, nên không đưa ra thời lượng ước tính.</p>
<p>Thư mục gốc chứa ký tự có dấu khiến script khởi động Spark trên Windows báo lỗi đường dẫn. Ánh xạ tạm thư mục hiện tại sang <code>X:</code>, đặt <code>JAVA_HOME</code> vào JDK 17 và các biến <code>SPARK_HOME</code>, <code>PYSPARK_PYTHON</code> theo <code>X:</code> đã khắc phục. Các tệp vẫn ở thư mục gốc ban đầu. Lệnh tái lập nằm trong README.</p>
<h2>3. Nguồn dữ liệu và giới hạn</h2>
<p><code>data/raw/hour.csv</code> là dữ liệu <b>mô phỏng</b> do <code>scripts/generate_data.py</code> sinh với seed 2026. Tệp gồm 17.544 bản ghi giờ, 17 cột, giai đoạn 2011–2012. Dữ liệu không phản ánh hành vi thuê xe thực; nguồn và lịch sử tệp được ghi trong <code>data/PROVENANCE.md</code>. Cấu trúc tham khảo UCI Bike Sharing; giấy phép CC BY 4.0 của UCI không tự động áp dụng cho tệp mô phỏng.</p>
<div class="page"></div><h2>4. Mã thực thi và nguyên lý Spark</h2>
<p><code>scripts/common.py</code> tạo <code>SparkSession</code> với <code>local[2]</code>. Đây là hai luồng xử lý trên một máy, không phải cluster nhiều máy. <code>spark.range</code>, <code>withColumn</code>, <code>groupBy</code> là các bước tạo hoặc biến đổi DataFrame; <code>count</code>, <code>show</code> và <code>collect</code> là action kích hoạt tính toán. Spark trì hoãn thực thi các transformation cho đến action (lazy evaluation). <code>spark.stop()</code> giải phóng phiên Spark.</p>
<pre>{html.escape(code_excerpt)}</pre>
<p class="small"><b>Hình 2.</b> Trích <code>scripts/lab1_explore.py</code>, dòng 12–25: đọc CSV với header và inferSchema, in schema và 10 dòng đầu, rồi tính thống kê. Toàn bộ mã nằm trong repo.</p>
<h2>5. Kết quả smoke test và thay đổi cá nhân</h2>
<table><tr><th>Lần chạy</th><th>Số dòng</th><th>Nhóm</th><th>Số dòng mỗi nhóm</th><th>Partition</th></tr>
<tr><td>Mặc định</td><td>{five['rows']}</td><td>0–4 (5)</td><td>2.000</td><td>{five['partitions']}</td></tr>
<tr><td>Tham số --groups 10</td><td>{ten['rows']}</td><td>0–9 (10)</td><td>1.000</td><td>{ten['partitions']}</td></tr>
<tr><td>Chạy lại mặc định</td><td>{five['rows']}</td><td>0–4 (5)</td><td>2.000</td><td>{five['partitions']}</td></tr></table>
<p><b>Bảng 2.</b> Kết quả Spark thật lưu tại <code>smoke_5.json</code>, <code>smoke_10.json</code> và log tương ứng. Thay đổi cá nhân: thêm tham số <code>--groups</code> với lựa chọn 5 hoặc 10, điều chỉnh phép modulo và các assert. Tổng dòng giữ nguyên; số bản ghi mỗi nhóm giảm một nửa khi tăng số nhóm gấp đôi. Chạy mặc định sau phép thử xác nhận 5 nhóm.</p>
<div class="page"></div><h2>6. Khảo sát dữ liệu bằng Spark</h2>
<p><code>spark.read.csv(header=True, inferSchema=True)</code> đọc {explore['rows']:,} dòng và {explore['columns']} cột. Schema suy luận: {html.escape(schema)}.</p>
<table><tr><th>ID</th><th>Ngày</th><th>Giờ</th><th>temp</th><th>hum</th><th>cnt (lượt/giờ)</th></tr>{sample}</table>
<p><b>Bảng 3.</b> Mười dòng đầu từ Spark, trích 6 cột để dễ đọc. Dòng đầu có 36 lượt thuê lúc 0 giờ ngày 01/01/2011 trong dữ liệu mô phỏng.</p>
<table><tr><th>Biến</th><th>Count</th><th>Mean</th><th>Stddev mẫu</th><th>Min</th><th>Max</th></tr>{stats}</table>
<p><b>Bảng 4.</b> Kết quả <code>describe()</code> từ Spark; <code>temp</code>, <code>hum</code>, <code>windspeed</code> là thang chuẩn hóa, <code>cnt</code> đo lượt/giờ. Trung bình <code>cnt</code> khoảng 143,09 lượt/giờ chỉ mô tả dữ liệu mô phỏng. Kết quả tương ứng với phép kiểm tra CSV độc lập; sai khác chữ số cuối là do số thực.</p>
<div class="page"></div><h2>7. Từ điển dữ liệu và lựa chọn đặc trưng</h2>
<table><tr><th>Thuộc tính</th><th>Ý nghĩa</th><th>Thuộc tính</th><th>Ý nghĩa</th></tr>
<tr><td>instant</td><td>ID dòng</td><td>dteday</td><td>Ngày</td></tr>
<tr><td>season</td><td>Mùa</td><td>yr</td><td>Năm 2011/2012</td></tr>
<tr><td>mnth</td><td>Tháng</td><td>hr</td><td>Giờ</td></tr>
<tr><td>holiday</td><td>Ngày lễ</td><td>weekday</td><td>Thứ trong tuần</td></tr>
<tr><td>workingday</td><td>Ngày làm việc</td><td>weathersit</td><td>Mức thời tiết</td></tr>
<tr><td>temp</td><td>Nhiệt độ chuẩn hóa</td><td>atemp</td><td>Nhiệt độ cảm nhận chuẩn hóa</td></tr>
<tr><td>hum</td><td>Độ ẩm chuẩn hóa</td><td>windspeed</td><td>Tốc độ gió chuẩn hóa</td></tr>
<tr><td>casual</td><td>Khách không đăng ký</td><td>registered</td><td>Khách đăng ký</td></tr>
<tr><td>cnt</td><td>Tổng lượt thuê; biến mục tiêu</td><td></td><td></td></tr></table>
<p><b>Bảng 5.</b> Toàn bộ 17 cột. Các đặc trưng tiềm năng gồm <code>hr</code>, <code>weekday</code>, <code>workingday</code>, <code>season</code>, <code>holiday</code>, <code>temp</code> và <code>hum</code>. Chỉ dùng thông tin thời tiết nếu sẵn có lúc dự báo. Vì <code>cnt = casual + registered</code>, dùng hai cột này của cùng giờ làm đầu vào sẽ gây rò rỉ mục tiêu. <code>instant</code> là ID, không mặc định là đặc trưng.</p>
<h2>8. Trả lời câu hỏi kiểm tra</h2>
<p><b>1. local[2] là gì?</b> Spark dùng hai luồng thực thi trên cùng máy; không có worker ở máy khác.</p>
<p><b>2. Lazy evaluation là gì?</b> Các transformation chỉ tạo kế hoạch xử lý. Spark thực thi khi gặp action như <code>count()</code> hoặc <code>collect()</code>.</p>
<p><b>3. Transformation và action khác nhau thế nào?</b> <code>withColumn()</code>, <code>groupBy()</code> tạo DataFrame mới; <code>count()</code>, <code>show()</code> trả kết quả hoặc hiển thị dữ liệu.</p>
<p><b>4. Máy đã dùng có cấu hình gì?</b> Windows 10 Pro 64-bit, CPU 4 luồng logic, RAM 8.45 GB, Python 3.11.9, JDK 17.0.21, PySpark 3.5.10.</p>
<p><b>5. Dự báo biến nào và tránh rò rỉ ra sao?</b> Mục tiêu là <code>cnt</code>. Có thể xét giờ, thứ, mùa, ngày làm việc, ngày lễ và thời tiết sẵn có. Không dùng <code>casual</code> và <code>registered</code> cùng giờ vì tổng của chúng bằng <code>cnt</code>.</p>
<h2>9. Kết luận, minh chứng và tài liệu</h2>
<p>Spark local đã chạy được, hai phép chia nhóm đúng kỳ vọng và dữ liệu CSV được đọc, suy luận schema và thống kê thành công. Minh chứng máy đọc được gồm <code>smoke_5_terminal.txt</code>, <code>smoke_10_terminal.txt</code>, <code>exploration_terminal.txt</code> và các JSON cùng thư mục. Chúng là log thật của phiên chạy, không phải ảnh chụp màn hình.</p>
<p>Tham khảo: <code>Lab1.pdf</code>; Apache Spark 3.5.10; Fanaee-T (2013), UCI Bike Sharing, DOI 10.24432/C5W894</p>
<p><b>GitHub dự kiến:</b> https://github.com/vansang1010/ADM-2026-B26CHHT090-</p>
</body></html>"""
(OUT / "ADM_B26CHHT090_Lab01.html").write_text(body, encoding="utf-8")
print("Lab 1 HTML report generated")
