import ast
import re
import unittest
from pathlib import Path

# The module needs cloud libraries at import time, so only the pure function is loaded.
source = (Path(__file__).parent / 'lambda_function.py').read_text(encoding='utf-8')
function = next(n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == 'merchant_name')
scope = {'re': re}
exec(compile(ast.Module(body=[function], type_ignores=[]), 'merchant_name', 'exec'), scope)
merchant_name = scope['merchant_name']


class MerchantNameTests(unittest.TestCase):
    def test_empty_store_name_falls_back_to_the_point_of_sale(self):
        row = {'STORE_NAME': float('nan'), 'POS_NAME': 'DISCO SANTA FE 0022003', 'SALE_DETAIL': '"otra"'}
        self.assertEqual(merchant_name(row), 'DISCO SANTA FE 0022003')

    def test_codes_and_item_lists_are_not_names(self):
        row = {'POS_NAME': '206020.0', 'SALE_DETAIL': '"Yogur" + 21 Item adicional', 'PAYER_NAME': 'Yo'}
        self.assertEqual(merchant_name(row), '')
        self.assertEqual(merchant_name({'SALE_DETAIL': '"Merpago*iplan"'}), 'Merpago*iplan')
        self.assertEqual(merchant_name({'SALE_DETAIL': '"Varios"'}), '')


if __name__ == '__main__':
    unittest.main()
