import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_finance_balance import ApiBalanceTests as Base  # noqa: E402
from test_income_routes import FakeTable  # noqa: E402
from test_payslip_negatives import ExtraSlipTests, TEXT  # noqa: E402


class Table(FakeTable):
    def get_item(self, Key, **_):
        item = self.items.get((Key['pk'], Key['sk']))
        return {'Item': dict(item)} if item else {}


class PayslipStorageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        Base.setUpClass()
        cls.api = Base.api

    def setUp(self):
        self.table = Table()
        for item in [patch.object(self.api, 'table', self.table), patch.object(self.api, 'put_audit')]:
            item.start()
            self.addCleanup(item.stop)

    def keys(self):
        return sorted(sk for _, sk in self.table.items)

    def test_salary_and_bonus_of_the_same_month_are_both_kept(self):
        for text in (ExtraSlipTests.BONUS, TEXT, TEXT, ExtraSlipTests.BONUS):
            self.api._store_payslip({'user_id': 'owner'}, text)
        self.assertEqual(len(self.keys()), 2)
        self.assertEqual(self.keys()[0], 'PAYSLIP#2026-04')

    def test_a_bonus_saved_before_this_rule_is_moved_not_overwritten(self):
        self.table.put_item(Item={'pk': 'USER#owner', 'sk': 'PAYSLIP#2026-04', 'period': '2026-04',
                                  'haberes': [{'concept': 'Gratif. Extraor. Anual', 'amount': 1}], 'fingerprint': 'abcdef12'})
        self.api._store_payslip({'user_id': 'owner'}, TEXT)
        self.assertEqual(self.keys(), ['PAYSLIP#2026-04', 'PAYSLIP#2026-04-extra-abcdef12'])


if __name__ == '__main__':
    unittest.main()
