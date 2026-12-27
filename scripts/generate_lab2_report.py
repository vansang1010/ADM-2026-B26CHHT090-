"""Build a Lab 2 report from verified JSON artifacts, without invented results."""
import html
import json
from pathlib import Path

from common import ROOT

REPORT = ROOT / 'reports/lab2'


def load(name):
    return json.loads((REPORT / name).read_text(encoding='utf-8'))


def vi_number(value):
    return f'{value:,}'.replace(',', '.')


preflight = load('preflight.json')
batch10 = load('batch_10.json')
batch15 = load('batch_15.json')
query = load('query.json')
stream1 = load('stream_1.json')
stream2 = load('stream_2.json')
check = load('independent_check.json')
assert check['all_pass'] and batch10['source_rows'] == batch10['bronze_rows'] == 17544
assert batch10['scale_demo_rows'] == 175440 and batch15['scale_demo_rows'] == 263160
assert stream1['received_events'] == stream2['received_events'] == 120
assert all((REPORT / name).is_file() for name in (
    'hourly_avg.png', 'schema_terminal.png', 'bronze_tree_terminal.png',
    'stream_files_terminal.png', 'stream_result_terminal.png',
    'checkpoint_terminal.png', 'comparison_terminal.png', 'stream_trigger2_terminal.png',
    'batch_terminal.png', 'query_terminal.png'))
assert all(len(list((REPORT / f'json_trigger{trigger}').glob('batch_*.json'))) == 4
           for trigger in (1, 2))

batch_lines = (ROOT / 'scripts/lab2_batch.py').read_text(encoding='utf-8').splitlines()
start = next(i for i, line in enumerate(batch_lines) if line.startswith('def add_event_ts'))
code = '\n'.join(f'{i + 1}: {batch_lines[i]}' for i in range(start, start + 6))
progress1 = ', '.join(str(p['num_input_rows']) for p in stream1['progress'])
progress2 = ', '.join(str(p['num_input_rows']) for p in stream2['progress'])
top_hours = ''.join(
    f"<tr><td>{item['hr']}</td><td>{item['n']}</td><td>{item['avg_cnt']:.2f}</td></tr>"
    for item in sorted(query['hourly'], key=lambda item: item['avg_cnt'], reverse=True)[:3])

document = f'''<!doctype html><html lang="vi"><head><meta charset="utf-8"><title>Lab 02 B26CHHT090</title>
<style>
@page {{size:A4;margin:15mm}} body {{font:13pt 'Times New Roman',serif;line-height:1.24;color:#172230}}
h1,h2,h3 {{font-size:13pt;color:#153d67;margin:10pt 0 5pt;font-weight:bold}}
p {{margin:5pt 0}} table {{border-collapse:collapse;width:100%;font-size:13pt;margin:6pt 0}}
th,td {{border:1px solid #98a6b5;padding:4pt;vertical-align:top}} th {{background:#e8eff7}}
pre,code {{font:13pt 'Times New Roman',serif}} pre {{background:#f3f6f8;padding:6pt;white-space:pre-wrap}}
.page {{break-before:page}} .figure {{width:100%;height:auto}} .chart {{width:100%;max-height:112mm;object-fit:contain}}
.appendix img {{width:100%;max-height:235mm;object-fit:contain}} .small {{font-size:13pt}}
</style></head><body>
<h1>LAB 02 — THU THẬP, LƯU TRỮ VÀ STREAMING LOCAL</h1>
<p><b>Học viên:</b> ĐÀO VĂN SÁNG — B26CHHT090. <b>Học phần:</b> Khai phá dữ liệu nâng cao. <b>Ngày thực hiện:</b> 27/12/2026.</p>
<h2>1. Mục tiêu, môi trường và nguồn dữ liệu</h2>
<p>Mục tiêu: (1) hiểu nguồn, schema và provenance; (2) CSV → Bronze Parquet phân vùng <code>yr,mnth</code>; (3) truy vấn SQL và đối soát số dòng; (4) mô phỏng Structured Streaming file source/checkpoint; (5) phân biệt dữ liệu lớn thật với bản sao phục vụ thử nghiệm.</p>
<p>Chạy local trên Windows 10 Pro 64-bit, Python {preflight['python']}, PySpark {preflight['pyspark']}, Temurin JDK 17; Spark <code>local[2]</code>. Máy có 4 luồng logic và khoảng 8,45 GB RAM. Thư mục có dấu được ánh xạ tạm thành <code>X:</code> khi chạy Spark.</p>
<p>Nguồn: <code>data/raw/hour.csv</code> synthetic, seed 2026, {vi_number(preflight['rows'])} dòng và {len(preflight['columns'])} cột, giai đoạn 2011–2012. SHA-256: <code>{preflight['sha256']}</code>. Gói starter không nêu giấy phép riêng cho tệp synthetic; không gán giấy phép CC BY 4.0 của UCI cho nó. Cấu trúc tham khảo Fanaee-T (2013), UCI Bike Sharing, DOI 10.24432/C5W894. Kết quả chỉ mô tả dữ liệu mô phỏng.</p>
<p><b>Sơ đồ 1.</b> CSV → Spark batch → Bronze Parquet (<code>yr,mnth</code>) → SQL; cùng CSV → JSON producer → Spark micro-batch → Stream Bronze Parquet + checkpoint. Batch đọc tập dữ liệu hữu hạn, còn file source nhận tệp mới theo thời gian.</p>
<h2>2. Batch ingestion và kiểm tra</h2>
<pre>{html.escape(code)}</pre>
<p><b>Hình 1.</b> Trích <code>scripts/lab2_batch.py</code>, dòng {start + 1}–{start + 6}: ghép ngày/giờ thành <code>event_ts</code>. Test fixture kiểm tra giờ 0, 23, giờ sai và round-trip Parquet.</p>
<table><tr><th>Chỉ tiêu</th><th>Kỳ vọng</th><th>Thực đo</th></tr>
<tr><td>CSV nguồn</td><td>17.544 dòng</td><td>{vi_number(batch10['source_rows'])}</td></tr>
<tr><td>Bronze đọc lại</td><td>Bằng CSV</td><td>{vi_number(batch10['bronze_rows'])}</td></tr>
<tr><td><code>event_ts</code> lỗi</td><td>0</td><td>{batch10['null_event_ts']}</td></tr>
<tr><td>Thư mục <code>yr/mnth</code></td><td>24</td><td>{len(batch10['partition_directories'])}</td></tr></table>
<p><b>Bảng 1.</b> Đối soát dòng và phân vùng. <code>partitionBy(yr,mnth)</code> lưu dữ liệu theo năm/tháng; truy vấn lọc trên hai cột có thể bỏ qua partition không liên quan. Chuyển CSV sang Parquet không làm đổi số bản ghi.</p>

<div class="page"></div><h2>3. Spark SQL và truy vấn cá nhân theo giờ</h2>
<p>Truy vấn gốc nhóm theo <code>yr,mnth</code>; truy vấn tự sửa nhóm theo <code>hr</code>: <code>{html.escape(query['hourly_sql'])}</code>. Cả tổng số dòng nhóm tháng và giờ đều bằng {vi_number(query['sum_hourly_rows'])}. Physical plan lọc <code>yr=0,mnth=1</code> có <code>PartitionFilters</code>; bản đầy đủ lưu ở <code>partition_plan.txt</code>.</p>
<img class="chart" style="max-height:95mm" src="hourly_avg.png" alt="Biểu đồ AVG(cnt) theo giờ">
<p><b>Hình 2.</b> AVG(cnt) theo giờ, đơn vị lượt/giờ. Nhóm cao nhất là giờ <b>{query['highest_hour']['hr']}</b> với <b>{query['highest_hour']['avg_cnt']:.2f}</b> lượt/giờ (n={query['highest_hour']['n']}); phép tính CSV độc lập khớp bảng Spark SQL. Đây là đặc điểm của bộ mô phỏng, không suy rộng thành nhu cầu thực.</p>
<table><tr><th>Giờ (h)</th><th>Số bản ghi (dòng)</th><th>AVG(cnt) (lượt/giờ)</th></tr>{top_hours}</table>
<p><b>Bảng 2.</b> Ba giờ có AVG(cnt) cao nhất theo Spark SQL. Giờ 17 đứng đầu; bảng đủ 24 giờ có trong <code>query.json</code>.</p>
<div class="page"></div><h2>4. Structured Streaming và checkpoint</h2>
<p>Producer lấy 120 bản ghi đầu, phát lần lượt 4 file JSON × 30 sự kiện bằng tệp tạm rồi đổi tên. <code>readStream</code> dùng schema tường minh; <code>writeStream</code> ghi Parquet và checkpoint. File source mô phỏng sự kiện gần thời gian thực, không phải Kafka hay hệ thống phân tán nhiều máy.</p>
<table><tr><th>maxFilesPerTrigger</th><th>File / sự kiện nhận</th><th>Progress: số dòng từng micro-batch</th></tr>
<tr><td>1</td><td>{stream1['emitted_files']} / {stream1['received_events']}</td><td>{progress1}</td></tr>
<tr><td>2</td><td>{stream2['emitted_files']} / {stream2['received_events']}</td><td>{progress2}</td></tr></table>
<p><b>Bảng 3.</b> Hai lượt có 120 ID duy nhất, khớp chính xác tập đầu vào, không có timestamp lỗi; checkpoint được tạo. Dự đoán giá trị 2 cho phép tối đa hai file mới/trigger, nhưng không ấn định đúng hai trigger. Thực nghiệm có một micro-batch 60 dòng ở biến thể 2.</p>
<p>Bốn file gốc của mỗi lượt được lưu tại <code>reports/lab2/json_trigger1/</code> và <code>json_trigger2/</code>. Log và toàn bộ progress nằm trong <code>stream_1.json</code>, <code>stream_2.json</code>. Ảnh dưới đây cho thấy lệnh đọc kết quả của biến thể 2 và 120 event thực nhận.</p>
<img class="chart" src="stream_trigger2_terminal.png" alt="Kết quả biến thể maxFilesPerTrigger 2">
<p><b>Hình 3.</b> Terminal đọc JSON biến thể 2, đơn vị event. Kết quả 4 file, mỗi file 30 event, 120 event và 120 ID duy nhất; một số trigger có thể đọc hai file nếu đã có backlog.</p>

<div class="page"></div><h2>5. Thay đổi cá nhân, scale và giải thích</h2>
<table><tr><th>Kịch bản</th><th>Số dòng</th><th>Dung lượng Parquet</th></tr>
<tr><td>10×</td><td>{vi_number(batch10['scale_demo_rows'])}</td><td>{vi_number(batch10['scale_parquet_bytes'])} byte</td></tr>
<tr><td>15×</td><td>{vi_number(batch15['scale_demo_rows'])}</td><td>{vi_number(batch15['scale_parquet_bytes'])} byte</td></tr></table>
<p><b>Bảng 4.</b> Bản 15× nhiều hơn bản 10× {vi_number(batch15['scale_demo_rows'] - batch10['scale_demo_rows'])} dòng. Đây là sao chép cùng quan sát bằng <code>crossJoin</code>, không tạo mẫu độc lập và không chứng minh hiệu năng Spark cluster thật.</p>
<p><b>Hai khác biệt batch/streaming:</b> (1) batch xử lý tập CSV hữu hạn một lần, streaming xử lý file mới đến theo các micro-batch; (2) batch có kết quả sau job, streaming duy trì truy vấn và trạng thái tiến độ. Checkpoint lưu offsets/metadata/commits để hỗ trợ tiếp tục sau restart; demo này kiểm tra checkpoint tồn tại, chưa làm phép thử restart độc lập.</p>
<p><b>Thay đổi và kiểm thử:</b> mã starter được tham số hóa cho 10×/15× và 1/2 file mỗi trigger, thêm truy vấn theo giờ, kiểm tra ID/hash nguồn và giới hạn dọn thư mục demo. Có {len(check['checks'])} kiểm tra độc lập đều pass; unit test và test tích hợp Spark có log trong <code>reports/lab2/</code>. Lỗi kiểm thử đã xử lý: Python chuyển timestamp Spark UTC sang giờ máy khi <code>collect()</code>; phép đối chiếu được sửa để định dạng trong Spark. Đường dẫn có dấu cũng cần ổ ánh xạ <code>X:</code>.</p>
<h2>6. Kết luận và thông tin nộp</h2>
<p>Bronze giữ nguyên 17.544 dòng; SQL và CSV độc lập khớp; streaming nhận đủ 120 event ở hai cấu hình; scale 10×/15× đúng số dòng và có dung lượng đo thực. Log, JSON, ảnh terminal thật, SQL và biểu đồ được lưu trong <code>reports/lab2/</code>; Parquet/checkpoint là đầu ra local để chạy lại, không đưa lên GitHub.</p>
<p><b>Tham khảo:</b> Lab2.pdf; Apache Spark 3.5.10; Fanaee-T (2013), UCI Bike Sharing, DOI 10.24432/C5W894. <b>Khai báo AI:</b> AI hỗ trợ test và soạn báo cáo theo quy định mà Người thực hiện yêu cầu; các số liệu nêu trên được chạy và đối chiếu từ tệp kết quả thật.</p>
<p><b>GitHub:</b> https://github.com/vansang1010/ADM-2026-B26CHHT090- ; tag dự kiến lab02.<br>SHA của commit chứa chính PDF sẽ được cung cấp cùng PDF trên LMS.</p>

<div class="page appendix"><h2>Phụ lục A — ảnh terminal thật: schema và Bronze</h2>
<p><b>Hình A1.</b> Lệnh đọc log Spark và schema CSV suy luận, có <code>event_ts</code>.</p><img src="schema_terminal.png">
<p><b>Hình A2.</b> Cây Bronze có thư mục <code>yr=</code> và <code>mnth=</code>; toàn bộ 24 partition ghi trong JSON.</p><img src="bronze_tree_terminal.png">
<div class="page appendix"><h2>Phụ lục B — ảnh terminal thật: streaming</h2>
<p><b>Hình B1.</b> Bốn file JSON nguồn được phát theo trình tự.</p><img src="stream_files_terminal.png">
<p><b>Hình B2.</b> Lệnh đọc JSON xác nhận 120 sự kiện và 120 ID duy nhất.</p><img src="stream_result_terminal.png">
<div class="page appendix"><h2>Phụ lục C — ảnh terminal thật: checkpoint và đối soát</h2>
<p><b>Hình C1.</b> Checkpoint có offsets, commits và sources.</p><img src="checkpoint_terminal.png">
<p><b>Hình C2.</b> Lệnh đọc kết quả kiểm chứng độc lập cho scale 10×/15×.</p><img src="comparison_terminal.png">
<div class="page appendix"><h2>Phụ lục D — ảnh terminal thật: nạp dữ liệu và SQL</h2>
<p><b>Hình D1.</b> Kết quả nạp CSV → Bronze; đơn vị dòng.</p><img src="batch_terminal.png">
<p><b>Hình D2.</b> Truy vấn theo giờ và kiểm tra tổng số dòng; đơn vị lượt/giờ và dòng.</p><img src="query_terminal.png">
</body></html>'''

(REPORT / 'ADM_B26CHHT090_Lab02.html').write_text(document, encoding='utf-8')
print('Lab 2 HTML report generated')
