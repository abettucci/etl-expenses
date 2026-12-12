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

    def test_bad_filters_are_refused(self):
        for params in ({'month': '2026-13'}, {'source': 'x'}, {'missing': 'todo'}, {'offset': '-1'}):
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


if __name__ == '__main__':
    unittest.main()
