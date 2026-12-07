import sys
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import data_explorer  # noqa: E402
import forecast  # noqa: E402
import fx  # noqa: E402


class SourceTests(unittest.TestCase):
    def test_mercado_pago_is_split_by_how_it_was_paid(self):
        self.assertEqual(forecast.source_label('mp_data', 'available_money'), 'Mercado Pago · dinero en cuenta')
        self.assertEqual(forecast.source_label('mp_data', 'Tarjeta de crédito'), 'Mercado Pago · tarjeta de crédito')
        self.assertEqual(forecast.source_label('bank_payments', None), 'Tarjeta de crédito Santander')

    def test_breakdown_adds_up_to_the_total(self):
        rows = [{'source_label': 'a', 'amount_ars': 30.0}, {'source_label': 'b', 'amount_ars': 70.0}, {'source_label': 'a', 'amount_ars': 10.0}]
        result = forecast.breakdown_by_source(rows)
        self.assertEqual([(r['label'], r['amount_ars'], r['count']) for r in result], [('b', 70.0, 1), ('a', 40.0, 2)])
        self.assertAlmostEqual(sum(r['share'] for r in result), 1.0, places=3)

    def test_detail_uses_the_same_filters_as_the_totals(self):
        args = dict(project_id='demo-project', dataset='PRD', gastos_view='gastos_totales', mapping_table='m', use_mapping=False)
        for fragment in ("amount > 0", "divisa IN ('ARS', 'USD')", forecast.OWN_TRANSFER_CATEGORY):
            self.assertIn(fragment, forecast.expense_days_query(**args))
            self.assertIn(fragment, forecast.expense_detail_query(**args))


class PesoColumnTests(unittest.TestCase):
    def test_every_day_has_a_rate(self):
        rates = fx.daily_rates([(date(2026, 1, 2), 100.0), (date(2026, 1, 5), 110.0)], until=date(2026, 1, 6))
        self.assertEqual([r for _, r in rates], [100.0, 100.0, 100.0, 110.0, 110.0])
        self.assertEqual(fx.daily_rates([], until=date(2026, 1, 6)), [])

    def test_movements_can_be_sorted_by_the_peso_equivalent(self):
        filters = data_explorer.parse_transaction_params({'sort': 'monto_en_pesos'})
        sql, params = data_explorer.transactions_query('demo-project', 'PRD', 'gastos_totales', filters, rates=[(date(2026, 1, 2), 100.0)])
        self.assertIn('ORDER BY monto_en_pesos DESC', sql)
        self.assertIn(('fx_rates', 'ARRAY<FLOAT64>', [100.0]), params)


if __name__ == '__main__':
    unittest.main()
