import sys
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import income_entries  # noqa: E402

TODAY = date(2026, 12, 5)
VALID = {'date': '2026-12-01', 'amount': '150000.50', 'type': 'payment', 'description': '  Pago   de  Nico '}


class ValidateTests(unittest.TestCase):
    def test_valid_entry_is_normalized(self):
        entry = income_entries.validate(VALID, today=TODAY)
        self.assertEqual(entry['description'], 'Pago de Nico')
        self.assertEqual(entry['amount'], '150000.50')
        self.assertTrue(income_entries.entry_key(entry).startswith('INCOME_ENTRY#2026-12#'))

    def test_future_dates_zero_amounts_and_unknown_types_are_refused(self):
        for change in ({'date': '2026-12-06'}, {'amount': '0'}, {'amount': '-3'}, {'type': 'gift'}, {'date': 'ayer'}):
            with self.assertRaises(ValueError):
                income_entries.validate({**VALID, **change}, today=TODAY)


class TotalsTests(unittest.TestCase):
    def test_entries_add_up_with_the_old_monthly_total(self):
        totals = income_entries.month_totals(
            [{'month': '2026-11', 'amount': '100.00'}],
            [{'sk': 'INCOME_ENTRY#2026-11#a', 'amount': '50.25'}, {'sk': 'INCOME_ENTRY#2026-12#b', 'amount': '10.00'}])
        self.assertEqual(totals, [{'month': '2026-11', 'amount': Decimal('150.25')}, {'month': '2026-12', 'amount': Decimal('10.00')}])


class SuggestTests(unittest.TestCase):
    def test_reads_amount_and_date_from_a_receipt(self):
        guess = income_entries.suggest_from_text('Comprobante 03/12/2026\nImporte $ 45.300,50\nComisión $ 0,00', today=TODAY)
        self.assertEqual(guess, {'amount': '45300.50', 'date': '2026-12-03'})

    def test_nothing_recognizable_gives_empty_guess(self):
        self.assertEqual(income_entries.suggest_from_text('hola', today=TODAY), {'amount': None, 'date': None})


if __name__ == '__main__':
    unittest.main()
