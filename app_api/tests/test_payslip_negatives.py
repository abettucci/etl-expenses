"""Payslips with negative lines. Every figure here is invented."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import payslip  # noqa: E402

TEXT = """Periodo abonado
Abril 2026 -
Fecha y lugar de pago
01.05.2026 , Bs.As
 Concepto Unidad
Haberes
Con aporte Sin aporte Descuentos
Sueldo Basico        30,00    1.000.000,00
Pago de Vacaciones        10,00      400.000,00
Dto Días No Trab Vac        10,00      300.000,00-
R-Dto Días No Trabajados         1,00       50.000,00-
Aporte SIJP sobre sueldo        11,00      110.000,00
Aj Aporte O Soc s/Sdo       10.000,00-
Dif.imp.pago/dev. año ant      40.000,00-
Impuesto pagado/devuelto      100.000,00
Dto Gimnasio       15.000,00
Totales    1.050.000,00      175.000,00
 Total Neto                  875.000,00
"""


class ExtraSlipTests(unittest.TestCase):
    BONUS = """Periodo abonado
Abril 2026 -
 Concepto Unidad
Haberes
Con aporte Sin aporte Descuentos
Gratif. Extraor. Anual      200.000,00
Aporte SIJP sobre sueldo       22.000,00
Totales      200.000,00       22.000,00
 Total Neto                  178.000,00
"""

    def test_a_bonus_does_not_share_the_key_of_the_monthly_salary(self):
        salary, bonus = payslip.parse_payslip(TEXT), payslip.parse_payslip(self.BONUS)
        self.assertEqual((salary['id'], salary['kind']), ('2026-04', 'regular'))
        self.assertEqual(bonus['kind'], 'extra')
        self.assertTrue(bonus['id'].startswith('2026-04-extra-'))
        self.assertEqual(bonus['period_label'], 'Abril 2026 (extra)')

    def test_averages_use_salaries_and_history_keeps_both(self):
        summary = payslip.summarize([payslip.parse_payslip(TEXT), payslip.parse_payslip(self.BONUS)])
        self.assertEqual((summary['count'], len(summary['months']), summary['averages']['net']), (1, 2, 875000.0))


class NegativeLineTests(unittest.TestCase):
    def setUp(self):
        self.slip = payslip.parse_payslip(TEXT)

    def test_totals_reconcile_with_trailing_minus_signs(self):
        self.assertEqual((self.slip['gross'], self.slip['deductions'], self.slip['net']), (1050000.0, 175000.0, 875000.0))

    def test_days_not_worked_reduce_income_instead_of_adding_a_deduction(self):
        income = {h['concept']: h['amount'] for h in self.slip['haberes']}
        self.assertEqual(income['Dto Días No Trab Vac'], -300000.0)
        self.assertEqual(income['R-Dto Días No Trabajados'], -50000.0)

    def test_tax_and_contribution_adjustments_are_deductions(self):
        deductions = {d['concept']: d['amount'] for d in self.slip['descuentos']}
        self.assertEqual(deductions['Dif.imp.pago/dev. año ant'], -40000.0)
        self.assertEqual(deductions['Aj Aporte O Soc s/Sdo'], -10000.0)

    def test_a_payslip_that_does_not_add_up_is_still_refused(self):
        with self.assertRaises(payslip.PayslipError):
            payslip.parse_payslip(TEXT.replace('875.000,00', '875.001,00'))


if __name__ == '__main__':
    unittest.main()
