import ast
import re
import unittest
from pathlib import Path

# The module needs AWS and pandas at import time, so only the pure function is loaded.
source = (Path(__file__).parent / 'lambda_function.py').read_text(encoding='utf-8')
function = next(n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == 'summarize_reports')
scope = {'re': re}
exec(compile(ast.Module(body=[function], type_ignores=[]), 'summarize_reports', 'exec'), scope)
summarize = scope['summarize_reports']


class ListReportsTests(unittest.TestCase):
    def test_only_new_reports_with_csv_names(self):
        rows = summarize([
            {'id': 2, 'file_name': 'settlement-1-2026-10-05-040000.xlsx', 'date_created': '2026-10-05T04:00:00.000-04:00',
             'begin_date': '2026-09-28T00:00:00Z', 'end_date': '2026-10-04T23:59:59Z', 'user_id': 99},
            {'id': 1, 'file_name': 'settlement-1-2026-09-01-040000.csv', 'date_created': '2026-09-01T04:00:00.000-04:00'},
        ], '2026-09-23')
        self.assertEqual(rows, [{'file_name': 'settlement-1-2026-10-05-040000.csv', 'report_id': '2',
                                 'created': '2026-10-05', 'begin': '2026-09-28', 'end': '2026-10-04'}])

    def test_an_error_answer_is_not_a_list(self):
        with self.assertRaises(ValueError):
            summarize({'message': 'unauthorized'}, '2026-09-23')


if __name__ == '__main__':
    unittest.main()
