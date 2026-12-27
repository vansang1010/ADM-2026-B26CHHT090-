"""Check the exported Lab 2 PDF against the verified run artifacts."""
import json

from pypdf import PdfReader

from common import ROOT
from lab2_core import write_json

report = ROOT / 'reports/lab2'
pdf = report / 'ADM_B26CHHT090_Lab02.pdf'
pages = PdfReader(pdf).pages
texts = [page.extract_text() for page in pages]
main = '\n'.join(texts[:4])
flat_main = ' '.join(main.split())
appendix = '\n'.join(texts[4:])
check = json.loads((report / 'independent_check.json').read_text(encoding='utf-8'))
font_names = {
    str(font.get_object().get('/BaseFont'))
    for page in pages[:4]
    for font in page['/Resources']['/Font'].get_object().values()
}
results = {
    'four_content_pages_plus_appendix': len(pages) == 8 and
        all('Phụ lục' not in text for text in texts[:4]) and
        all('Phụ lục' in text for text in texts[4:]),
    'student_course_and_goals': all(term in main for term in
        ('ĐÀO VĂN SÁNG', 'B26CHHT090', 'Khai phá dữ liệu nâng cao', 'Mục tiêu')),
    'required_measurements': all(term in main for term in
        ('17.544', '175.440', '263.160', '250.81', '120', 'PartitionFilters')),
    'required_explanations': all(term in main for term in
        ('synthetic', 'checkpoint', 'restart', 'bản sao', 'Khai báo AI')),
    'github_and_reference': all(term in main for term in
        ('ADM-2026-B26CHHT090-', 'lab02', '10.24432/C5W894')),
    'requested_closing_text': all(term in flat_main for term in
        ('AI hỗ trợ test và soạn báo cáo theo quy định mà Người thực hiện yêu cầu',
         'các số liệu nêu trên được chạy và đối chiếu từ tệp kết quả thật',
         'SHA của commit chứa chính PDF sẽ được cung cấp cùng PDF trên LMS')) and
        all(term not in flat_main for term in
            ('AI hỗ trợ phân tích đề', 'Học viên cần tự xem và giải thích bài trước khi nộp',
             'sau khi học viên duyệt commit/push')),
    'appendix_images': [len(page.images) for page in pages[4:]] == [2, 2, 2, 2],
    'times_new_roman_embedded': font_names and all('TimesNewRoman' in name for name in font_names),
    'independent_checks_pass': check['all_pass'],
    'json_originals_included': all(len(list((report / f'json_trigger{trigger}').glob('batch_*.json'))) == 4
                                   for trigger in (1, 2)),
}
result = {'pdf': pdf.name, 'pages': len(pages), 'content_pages': 4,
          'appendix_pages': len(pages) - 4, 'checks': results,
          'all_pass': all(results.values())}
write_json(report / 'report_check.json', result)
print(json.dumps(result, ensure_ascii=False, indent=2))
if not result['all_pass']:
    raise AssertionError('Lab 2 report check failed')
