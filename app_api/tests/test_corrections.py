import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import corrections  # noqa: E402

ITEM = {'source': 'mp_data', 'key': '123'}


def query(**params):
    return corrections.search_query(project='demo-project', dataset='PRD', view='gastos_totales', mapping_table='m',
                                    use_mapping=True, filters=corrections.parse_search(params))


class SearchTests(unittest.TestCase):
    def test_what_is_typed_travels_as_a_parameter(self):
        sql, params = query(q="disco' OR 1=1 %", month='2026-11')
        self.assertNotIn('disco', sql)
        self.assertEqual(dict((n, v) for n, _, v in params)['q'], "%disco' or 1=1 \\%%")

    def test_hand_corrections_win_over_the_mapping(self):
        sql, _ = query()
        self.assertLess(sql.index('g.categoria_manual'), sql.index('m.categoria'))

    def test_column_filters_and_sorting_are_parameters_or_from_a_fixed_list(self):
        sql, params = query(type='gasto', merchant="x' OR 1=1", category='comi', min_amount='1.000,50', max_amount='2500', sort='amount', dir='asc')
        named = dict((n, v) for n, _, v in params)
        self.assertEqual((named['type'], named['min_amount'], named['max_amount']), ('gasto', 1000.5, 2500.0))
        self.assertEqual(named['merchant_like'], "%x' or 1=1%")
        self.assertNotIn('1=1', sql)
        self.assertIn('ORDER BY ABS(amount) ASC, day DESC', sql)
        self.assertIn('ORDER BY day DESC', query()[0])

    def test_name_prefix_is_compared_the_way_the_loader_does(self):
        self.assertEqual(corrections.normalize_name(' Cabify  AR-1 é'), 'CABIFYAR1E')
        sql, params = query(starts="cabify ar 'x")
        self.assertIn('STARTS_WITH(', sql)
        self.assertEqual(dict((n, v) for n, _, v in params)['starts'], 'CABIFYARX')
        self.assertNotIn('cabify', sql.lower().replace('cabify', '', 0) if False else sql.replace('@starts', ''))

    def test_pending_filter_covers_missing_category_or_merchant(self):
        sql, _ = query(missing='any')
        self.assertIn("category = 'Sin categorizar' OR merchant = 'Sin comercio'", sql)

    def test_bad_filters_are_refused(self):
        for params in ({'month': '2026-13'}, {'source': 'x'}, {'missing': 'todo'}, {'offset': '-1'}, {'type': 'regalo'},
                       {'min_amount': 'mucho'}, {'sort': 'amount; DROP TABLE x'}, {'dir': 'up'}):
            with self.assertRaises(ValueError):
                corrections.parse_search(params)


class ChangeTests(unittest.TestCase):
    def test_items_and_changes_are_validated(self):
        self.assertEqual(corrections.parse_items({'items': [ITEM, ITEM]}), [('mp_data', '123')])
        for payload in ({}, {'items': []}, {'items': [{'source': 'otra', 'key': '1'}]}, {'items': [{'source': 'mp_data'}]}):
            with self.assertRaises(ValueError):
                corrections.parse_items(payload)
        self.assertEqual(corrections.parse_changes({'changes': {'category': '  Comida ', 'merchant': ''}}),
                         {'merchant': None, 'category': 'Comida', 'type': None, 'note': None})
        for changes in ({}, {'type': 'regalo'}, {'merchant': 'x' * 121}):
            with self.assertRaises(ValueError):
                corrections.parse_changes({'changes': changes})

    def test_saving_never_touches_the_source_tables(self):
        for sql in (corrections.save_query('demo-project', 'PRD'), corrections.revert_query('demo-project', 'PRD')):
            self.assertIn('.PRD.transaction_details`', sql)
            for table in ('mp_data`', 'bank_payments`', 'gastos_totales`'):
                self.assertNotIn(table, sql)


class ReimbursementTests(unittest.TestCase):
    def test_amount_and_target_are_validated(self):
        self.assertEqual(corrections.parse_reimbursement({'source': 'bank_payments', 'key': 'k', 'amount': '462000.50', 'note': ' efectivo '}),
                         ('bank_payments', 'k', 462000.5, 'efectivo'))
        self.assertEqual(corrections.parse_reimbursement({'source': 'bank_payments', 'key': 'k', 'amount': 0})[2], 0.0)
        for payload in ({}, {'source': 'x', 'key': 'k', 'amount': 1}, {'source': 'mp_data', 'key': 'k'},
                        {'source': 'mp_data', 'key': 'k', 'amount': -5}, {'source': 'mp_data', 'key': 'k', 'amount': '1,5'},
                        {'source': 'mp_data', 'key': 'k', 'amount': '12.345'}, {'source': 'mp_data', 'key': 'k', 'amount': 'NaN'},
                        {'source': 'mp_data', 'key': 'k', 'amount': True}):
            with self.assertRaises(ValueError, msg=payload):
                corrections.parse_reimbursement(payload)

    def test_queries_use_parameters_and_only_touch_transaction_details(self):
        merge = corrections.reimbursement_query('demo-project', 'PRD')
        self.assertIn('.PRD.transaction_details`', merge)
        for name in ('@source', '@key', '@amount', '@note'):
            self.assertIn(name, merge)
        for table in ('mp_data`', 'bank_payments`', 'gastos_totales`'):
            self.assertNotIn(table, merge)
        self.assertIn('@key', corrections.gross_query('demo-project', 'PRD', 'gastos_totales'))
        with self.assertRaises(ValueError):
            corrections.gross_query('demo-project', 'PRD', 'x`; DROP')


class PrefixRuleReadTests(unittest.TestCase):
    """Rules by start of name must show up when expenses are read, without ever repeating a row."""

    def test_the_merchant_and_category_expressions_fall_back_to_the_rule_after_exact_mappings(self):
        import forecast
        for use_mapping in (True,):
            _, _, merchant, category, _ = forecast._shared_expense_parts('demo-project', 'PRD', 'gastos_totales', 'm', use_mapping)
            self.assertLess(merchant.index('comercio_manual'), merchant.index('m.comercio_depurado'))
            self.assertLess(merchant.index('m.comercio_depurado'), merchant.index('g.comercio_regla'))
            self.assertLess(merchant.index('g.comercio_regla'), merchant.index('g.comercio AS'))
            self.assertLess(category.index('m.categoria'), category.index('g.categoria_regla'))
            self.assertLess(category.index('g.categoria_regla'), category.index('g.categoria AS'))

    def test_the_view_resolves_rules_once_per_name(self):
        from pathlib import Path
        view = (Path(__file__).resolve().parents[2] / 'sql' / 'gastos_totales.sql').read_text(encoding='utf-8')
        self.assertIn("LOWER(match_type) = 'regex'", view)
        self.assertIn('ARRAY_AGG(STRUCT(', view)          # one winning rule per (source, name): no row is repeated
        self.assertIn('SAFE.REGEXP_CONTAINS', view)        # a broken pattern is skipped, not an error
        self.assertIn('GROUP BY n.flow, n.comercio', view)


if __name__ == '__main__':
    unittest.main()
