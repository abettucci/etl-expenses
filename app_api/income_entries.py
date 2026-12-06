"""Individual incomes: a salary, a payment received, freelance work. Pure functions, no cloud calls.

The monthly income used by the balance is the sum of these entries plus the older
"monthly total" typed by hand, when one exists.
"""
from __future__ import annotations

import re
import uuid
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any

TYPES = ('salary', 'payment', 'freelance', 'other')
PREFIX = 'INCOME_ENTRY#'
MAX_AMOUNT = Decimal('999999999999.99')


def _money(raw: Any) -> str:
    if not isinstance(raw, str) or not re.fullmatch(r'\d{1,12}(\.\d{1,2})?', raw):
        raise ValueError('El importe tiene que ser mayor a cero, con hasta dos decimales')
    amount = Decimal(raw)
    if amount <= 0 or amount > MAX_AMOUNT:
        raise ValueError('El importe tiene que ser mayor a cero')
    return format(amount.quantize(Decimal('.01')), '.2f')


def validate(payload: Any, *, today: date) -> dict[str, str]:
    if not isinstance(payload, dict):
        raise ValueError('Completá los datos del ingreso')
    try:
        when = date.fromisoformat(str(payload.get('date', '')))
    except ValueError:
        raise ValueError('La fecha no es válida') from None
    if when > today:
        raise ValueError('La fecha no puede ser futura')
    if when.year < 2000:
        raise ValueError('La fecha no es válida')
    kind = payload.get('type')
    if kind not in TYPES:
        raise ValueError('Elegí el tipo de ingreso')
    description = ' '.join(str(payload.get('description') or '').split())
    if len(description) > 80:
        raise ValueError('La descripción puede tener hasta 80 caracteres')
    return {'date': when.isoformat(), 'amount': _money(payload.get('amount')), 'type': kind,
            'description': description, 'currency': 'ARS'}


def entry_key(entry: dict[str, str], entry_id: str | None = None) -> str:
    return f"{PREFIX}{entry['date'][:7]}#{entry_id or uuid.uuid4().hex}"


def parse_key(sort_key: str) -> tuple[str, str]:
    _, month, entry_id = sort_key.split('#', 2)
    return month, entry_id


def valid_ids(month: str, entry_id: str) -> bool:
    return bool(re.fullmatch(r'20\d{2}-(0[1-9]|1[0-2])', month or '') and re.fullmatch(r'[a-z0-9-]{1,64}', entry_id or ''))


def public(item: dict[str, Any]) -> dict[str, Any]:
    month, entry_id = parse_key(item['sk'])
    return {'id': entry_id, 'month': month, 'date': item['date'], 'amount': float(item['amount']),
            'type': item['type'], 'description': item.get('description', ''), 'source': item.get('source', 'manual')}


def month_totals(base_rows: list[dict[str, Any]], entry_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """base_rows are {'month', 'amount'} totals; entry_rows are stored entries."""
    totals: dict[str, Decimal] = {}
    for row in base_rows:
        totals[row['month']] = totals.get(row['month'], Decimal('0')) + Decimal(str(row['amount']))
    for item in entry_rows:
        month = parse_key(item['sk'])[0]
        totals[month] = totals.get(month, Decimal('0')) + Decimal(str(item['amount']))
    return [{'month': month, 'amount': amount} for month, amount in sorted(totals.items())]


_AMOUNT = re.compile(r'\$\s*(\d{1,3}(?:\.\d{3})+(?:,\d{1,2})?|\d+(?:,\d{1,2})?)')
_DATE = re.compile(r'\b(\d{1,2})[/-](\d{1,2})[/-](20\d{2})\b')


def suggest_from_text(text: str, *, today: date) -> dict[str, str | None]:
    """Best guess from a generic receipt. It only pre-fills the form: the person confirms it."""
    amounts = []
    for raw in _AMOUNT.findall(text or ''):
        try:
            value = Decimal(raw.replace('.', '').replace(',', '.'))
        except InvalidOperation:
            continue
        if 0 < value <= MAX_AMOUNT:
            amounts.append(value)
    when = None
    for day, month, year in _DATE.findall(text or ''):
        try:
            candidate = date(int(year), int(month), int(day))
        except ValueError:
            continue
        if candidate <= today:
            when = candidate.isoformat()
            break
    return {'amount': format(max(amounts).quantize(Decimal('.01')), '.2f') if amounts else None, 'date': when}


def payslip_incomes(payslips: list[dict[str, Any]], entry_rows: list[dict[str, Any]], typed_months: set[str],
                    *, today: date) -> list[dict[str, Any]]:
    """Rows for payslips that have no income entry yet, so every uploaded payslip counts once.

    The money is counted in the month it was paid (or the payslip month when the
    pay date is unknown). A month with a hand-typed total already includes it.
    """
    covered = {parse_key(row['sk'])[1] for row in entry_rows}
    rows = []
    for slip in payslips:
        entry_id = f"payslip-{slip.get('id') or slip.get('period')}"
        if entry_id in covered or not slip.get('net'):
            continue
        try:
            when = date.fromisoformat(str(slip.get('pay_date') or f"{slip['period']}-28")[:10])
        except (ValueError, KeyError):
            continue
        when = min(when, today)
        if when.isoformat()[:7] in typed_months:
            continue
        rows.append({'sk': f"{PREFIX}{when.isoformat()[:7]}#{entry_id}", 'date': when.isoformat(),
                     'amount': format(Decimal(str(slip['net'])).quantize(Decimal('.01')), '.2f'), 'type': 'salary',
                     'description': f"Sueldo {slip.get('period_label') or slip['period']}"[:80], 'source': 'payslip'})
    return rows
