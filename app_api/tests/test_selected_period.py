import sys
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import income_entries  # noqa: E402
import period_comparisons  # noqa: E402
from insights import build_insights  # noqa: E402

AS_OF = date(2026, 12, 6)
ROWS = [{'month_start': f'2026-{month:02d}-01', 'merchant': 'Coto', 'category': 'Comida', 'amount': month * 100}
        for month in range(1, 13)]


class InsightsPeriodTests(unittest.TestCase):
    def test_a_past_month_compares_with_the_one_before_it(self):
        result = build_insights(ROWS, as_of=AS_OF, period=(date(2026, 5, 1), date(2026, 5, 1)))
        latest = result['latest']
        self.assertEqual((latest['month'], latest['total'], latest['previous_total'], latest['baseline_total']), ('2026-05', 500, 400, 300))
        self.assertEqual(result['months'][-1]['month'], '2026-05')

    def test_a_range_is_added_up_and_compared_with_the_same_length(self):
        result = build_insights(ROWS, as_of=AS_OF, period=(date(2026, 7, 1), date(2026, 9, 1)))
        latest = result['latest']
        self.assertEqual((latest['from'], latest['months'], latest['total'], latest['previous_total']), ('2026-07', 3, 2400, 1500))
        self.assertEqual(result['categories'][0]['current'], 2400)

    def test_a_month_without_data_before_it_has_no_percentages(self):
        result = build_insights(ROWS, as_of=AS_OF, period=(date(2026, 1, 1), date(2026, 1, 1)))
        self.assertIsNone(result['latest']['change_pct'])
        self.assertEqual(result['new_merchants'], [])

    def test_default_view_is_unchanged(self):
        self.assertEqual(build_insights(ROWS, as_of=AS_OF)['latest']['month'], '2026-11')


class ComparisonPeriodTests(unittest.TestCase):
    def test_selected_range_scales_the_averages(self):
        result = period_comparisons.compare_periods(ROWS, as_of=date(2026, 9, 30), selected=[date(2026, 8, 1), date(2026, 9, 1)])
        item = result['categories']['items'][0]
        self.assertEqual((item['current'], item['avg_3m']), (1700, 1200))

    def test_payment_methods_follow_the_selection(self):
        rows = [{'month_start': '2026-08-01', 'method': 'a', 'amount': 5}, {'month_start': '2026-09-01', 'method': 'b', 'amount': 7}]
        result = period_comparisons.payment_share(rows, as_of=date(2026, 9, 30), selected=[date(2026, 9, 1)])
        self.assertEqual([m['name'] for m in result['methods']], ['b'])


class PayslipIncomeTests(unittest.TestCase):
    SLIP = {'period': '2026-10', 'period_label': 'Octubre 2026', 'pay_date': '2026-11-03', 'net': 1000}

    def rows(self, entries=(), typed=()):
        return income_entries.payslip_incomes([self.SLIP], list(entries), set(typed), today=AS_OF)

    def test_an_uploaded_payslip_counts_in_the_month_it_was_paid(self):
        row = self.rows()[0]
        self.assertEqual((row['sk'], row['amount']), ('INCOME_ENTRY#2026-11#payslip-2026-10', '1000.00'))

    def test_it_is_never_counted_twice(self):
        self.assertEqual(self.rows(entries=[{'sk': 'INCOME_ENTRY#2026-11#payslip-2026-10'}]), [])
        self.assertEqual(self.rows(typed=['2026-11']), [])

    def test_without_pay_date_the_payslip_month_is_used(self):
        rows = income_entries.payslip_incomes([dict(self.SLIP, pay_date=None)], [], set(), today=AS_OF)
        self.assertEqual(rows[0]['date'], '2026-10-28')


if __name__ == '__main__':
    unittest.main()
