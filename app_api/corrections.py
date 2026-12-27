"""Search movements and correct them by hand. Builds queries; no cloud calls.

Corrections live in transaction_details, next to the source data and never over
it, so they can be undone. The gastos_totales view applies them.
"""
from __future__ import annotations

import re
import unicodedata
from decimal import Decimal, InvalidOperation
from typing import Any

from forecast import _safe_identifier, _shared_expense_parts

TYPES = ('gasto', 'ingreso', 'retiro', 'transferencia propia', 'excluido')
SOURCES = ('bank_payments', 'bank_transfers', 'mp_data', 'mp_transfer_data', 'carrefour_data', 'supermarket_receipts')
MAX_ITEMS = 200
# What each sortable column sorts by. Only these ever reach the query.
SORTS = {'date': 'day', 'merchant': 'LOWER(merchant)', 'category': 'LOWER(category)', 'amount': 'ABS(amount)',
         'type': 'kind', 'source': 'source'}
PAGE = 100


def _text(value: Any, limit: int, label: str) -> str | None:
    if value is None:
        return None
    text = ' '.join(str(value).split())
    if len(text) > limit:
        raise ValueError(f'{label} admite hasta {limit} caracteres')
    return text or None


def _amount(value: Any) -> float | None:
    text = str(value if value is not None else '').strip().replace(' ', '')
    if not text:
        return None
    if ',' in text:  # Argentine format: 1.234,56
        text = text.replace('.', '').replace(',', '.')
    try:
        number = abs(float(text))
    except ValueError:
        raise ValueError('El importe no es válido') from None
    if number != number or number > 1e12:
        raise ValueError('El importe no es válido')
    return number


def normalize_name(value: Any) -> str:
    """Same as the loader: no accents, upper case, letters and digits only. Rules match on this text."""
    text = unicodedata.normalize('NFKD', str(value or '').strip()).encode('ascii', 'ignore').decode('ascii')
    return re.sub(r'[^A-Z0-9]+', '', text.upper())


def _like(value: str) -> str:
    return '%' + value.lower().replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_') + '%'


def parse_search(params: dict[str, Any]) -> dict[str, Any]:
    params = params or {}
    month = str(params.get('month') or '')
    if month and not re.fullmatch(r'20\d{2}-(0[1-9]|1[0-2])', month):
        raise ValueError('El mes va como AAAA-MM')
    source = str(params.get('source') or '')
    if source and source not in SOURCES:
        raise ValueError('La fuente no es válida')
    missing = str(params.get('missing') or '')
    if missing not in ('', 'categoria', 'comercio', 'any'):
        raise ValueError('El filtro no es válido')
    raw_offset = str(params.get('offset') or '0')
    if not raw_offset.isdigit() or int(raw_offset) > 100000:
        raise ValueError('La página no es válida')
    kind = str(params.get('type') or '')
    if kind and kind not in TYPES:
        raise ValueError('El tipo no es válido')
    sort = str(params.get('sort') or 'date')
    direction = str(params.get('dir') or 'desc')
    if sort not in SORTS or direction not in ('asc', 'desc'):
        raise ValueError('El orden no es válido')
    starts = normalize_name(_text(params.get('starts'), 80, 'El comienzo del nombre'))
    return {'q': _text(params.get('q'), 80, 'La búsqueda') or '', 'month': month, 'source': source, 'starts': starts,
            'missing': missing, 'offset': int(raw_offset), 'type': kind,
            'merchant': _text(params.get('merchant'), 80, 'El comercio') or '',
            'category': _text(params.get('category'), 60, 'La categoría') or '',
            'min_amount': _amount(params.get('min_amount')), 'max_amount': _amount(params.get('max_amount')),
            'sort': sort, 'dir': direction}


def search_query(*, project: str, dataset: str, view: str, mapping_table: str, use_mapping: bool,
                 filters: dict[str, Any]) -> tuple[str, list]:
    gastos, expense_date, merchant, category, mapping_join = _shared_expense_parts(
        project, dataset, view, mapping_table, use_mapping)
    where, params = [], []
    if filters['q']:
        where.append('(LOWER(merchant) LIKE @q OR LOWER(category) LIKE @q OR LOWER(raw_merchant) LIKE @q '
                     'OR LOWER(IFNULL(product, \'\')) LIKE @q OR LOWER(IFNULL(note, \'\')) LIKE @q '
                     'OR CAST(ABS(amount) AS STRING) LIKE @q)')
        escaped = filters['q'].lower().replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')
        params.append(('q', 'STRING', f'%{escaped}%'))
    if filters['month']:
        where.append("FORMAT_DATE('%Y-%m', day) = @month")
        params.append(('month', 'STRING', filters['month']))
    if filters['source']:
        where.append('source = @source')
        params.append(('source', 'STRING', filters['source']))
    if filters['starts']:
        where.append("STARTS_WITH(REGEXP_REPLACE(NORMALIZE(UPPER(raw_merchant), NFKD), r'[^A-Z0-9]+', ''), @starts)")
        params.append(('starts', 'STRING', filters['starts']))
    if filters['type']:
        where.append('kind = @type')
        params.append(('type', 'STRING', filters['type']))
    for name in ('merchant', 'category'):
        if filters[name]:
            where.append(f'LOWER({name}) LIKE @{name}_like')
            params.append((f'{name}_like', 'STRING', _like(filters[name])))
    if filters['min_amount'] is not None:
        where.append('ABS(amount) >= @min_amount')
        params.append(('min_amount', 'FLOAT64', filters['min_amount']))
    if filters['max_amount'] is not None:
        where.append('ABS(amount) <= @max_amount')
        params.append(('max_amount', 'FLOAT64', filters['max_amount']))
    if filters['missing'] == 'any':
        where.append("(category = 'Sin categorizar' OR merchant = 'Sin comercio')")
    if filters['missing'] == 'categoria':
        where.append("category = 'Sin categorizar'")
    if filters['missing'] == 'comercio':
        where.append("merchant = 'Sin comercio'")
    params.append(('offset', 'INT64', filters['offset']))
    query = f"""
    WITH normalized AS (
      SELECT {expense_date} AS day, {merchant} AS merchant, {category} AS category,
             IFNULL(CAST(g.comercio AS STRING), '') AS raw_merchant, CAST(g.producto AS STRING) AS product,
             CAST(g.detalles AS STRING) AS note, SAFE_CAST(g.monto_total AS FLOAT64) AS amount,
             SAFE_CAST(g.monto_bruto AS FLOAT64) AS gross, SAFE_CAST(g.reintegro AS FLOAT64) AS reimbursed,
             CAST(g.divisa AS STRING) AS currency, CAST(g.extraido_de AS STRING) AS source,
             CAST(g.transaction_key AS STRING) AS transaction_key, CAST(g.tipo_movimiento AS STRING) AS kind,
             (g.comercio_manual IS NOT NULL OR g.categoria_manual IS NOT NULL) AS corrected
      FROM {gastos} AS g
      {mapping_join}
      QUALIFY ROW_NUMBER() OVER (PARTITION BY g.extraido_de, g.transaction_key, CAST(g.monto_total AS STRING)) = 1
    )
    SELECT *, COUNT(*) OVER() AS total
    FROM normalized
    {'WHERE ' + ' AND '.join(where) if where else ''}
    ORDER BY {SORTS[filters['sort']]} {filters['dir'].upper()}, day DESC, ABS(amount) DESC, transaction_key
    LIMIT {PAGE} OFFSET @offset
    """
    return query, params


def parse_items(payload: Any) -> list[tuple[str, str]]:
    items = payload.get('items') if isinstance(payload, dict) else None
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_ITEMS:
        raise ValueError(f'Elegí entre 1 y {MAX_ITEMS} movimientos')
    pairs = []
    for item in items:
        source = str(item.get('source') or '') if isinstance(item, dict) else ''
        key = str(item.get('key') or '') if isinstance(item, dict) else ''
        if source not in SOURCES or not key or len(key) > 300:
            raise ValueError('Hay un movimiento que no es válido')
        pairs.append((source, key))
    return list(dict.fromkeys(pairs))


def parse_changes(payload: Any) -> dict[str, str | None]:
    changes = payload.get('changes') if isinstance(payload, dict) else None
    if not isinstance(changes, dict):
        raise ValueError('No hay cambios para guardar')
    kind = _text(changes.get('type'), 30, 'El tipo')
    if kind and kind not in TYPES:
        raise ValueError('El tipo no es válido')
    result = {'merchant': _text(changes.get('merchant'), 120, 'El comercio'),
              'category': _text(changes.get('category'), 60, 'La categoría'),
              'type': kind, 'note': _text(changes.get('note'), 200, 'La nota')}
    if not any(result.values()):
        raise ValueError('No hay cambios para guardar')
    return result


# Names created by hand, so they can be picked before any movement or rule uses them.
CATALOG_KINDS = {'category': 60, 'merchant': 120}


def catalog_key(kind: str, name: str) -> str:
    return f'CATALOG#{kind}#{name.casefold()}'


def parse_catalog_entry(payload: Any) -> tuple[str, str]:
    kind = str(payload.get('kind') or '') if isinstance(payload, dict) else ''
    if kind not in CATALOG_KINDS:
        raise ValueError('Elegí si es un comercio o una categoría')
    name = _text(payload.get('name'), CATALOG_KINDS[kind], 'El nombre')
    if not name:
        raise ValueError('Escribí un nombre')
    return kind, name


def parse_reimbursement(payload: Any) -> tuple[str, str, float, str | None]:
    """One expense and how much of it came back. Zero takes the reimbursement away."""
    if not isinstance(payload, dict):
        raise ValueError('Elegí el gasto y el monto que te devolvieron')
    source, key = parse_items({'items': [{'source': payload.get('source'), 'key': payload.get('key')}]})[0]
    raw = payload.get('amount')
    try:
        amount = float(Decimal(str(raw).strip())) if raw is not None and not isinstance(raw, bool) else None
    except (InvalidOperation, ValueError):
        amount = None
    if amount is None or not 0 <= amount <= 1e12 or round(amount, 2) != amount:
        raise ValueError('El monto tiene que ser cero o mayor, con hasta dos decimales')
    return source, key, amount, _text(payload.get('note'), 200, 'La nota')


def gross_query(project: str, dataset: str, view: str) -> str:
    """The expense as read from the source, and how many rows share its key (a reimbursement is per movement)."""
    source = f"`{_safe_identifier(project, 'project', project=True)}.{_safe_identifier(dataset, 'dataset')}.{_safe_identifier(view, 'view')}`"
    return f"""
    SELECT MAX(monto_bruto) AS gross, COUNT(*) AS lines, ANY_VALUE(divisa) AS currency
    FROM {source}
    WHERE extraido_de = @source AND transaction_key = @key AND tipo_movimiento = 'gasto'
    """


def reimbursement_query(project: str, dataset: str) -> str:
    return f"""
    MERGE {_table(project, dataset)} AS t
    USING (SELECT @source AS source, @key AS transaction_key) AS s
    ON t.extraido_de = s.source AND t.transaction_key = s.transaction_key
    WHEN MATCHED THEN UPDATE SET reintegro = IF(@amount > 0, @amount, NULL), detalles = COALESCE(@note, t.detalles),
      updated_at = CURRENT_TIMESTAMP(), updated_by = 'web'
    WHEN NOT MATCHED AND @amount > 0 THEN
      INSERT (extraido_de, transaction_key, reintegro, detalles, updated_at, updated_by)
      VALUES (s.source, s.transaction_key, @amount, @note, CURRENT_TIMESTAMP(), 'web')
    """


def _table(project: str, dataset: str) -> str:
    return f"`{_safe_identifier(project, 'project', project=True)}.{_safe_identifier(dataset, 'dataset')}.transaction_details`"


_PICKED = """(SELECT source, @keys[OFFSET(i)] AS transaction_key
             FROM UNNEST(@sources) AS source WITH OFFSET AS i)"""


def save_query(project: str, dataset: str) -> str:
    """Only the fields that were filled in replace what was there."""
    return f"""
    MERGE {_table(project, dataset)} AS t
    USING {_PICKED} AS s
    ON t.extraido_de = s.source AND t.transaction_key = s.transaction_key
    WHEN MATCHED THEN UPDATE SET
      comercio = COALESCE(@merchant, t.comercio), categoria = COALESCE(@category, t.categoria),
      tipo_movimiento = COALESCE(@type, t.tipo_movimiento), detalles = COALESCE(@note, t.detalles),
      updated_at = CURRENT_TIMESTAMP(), updated_by = 'web'
    WHEN NOT MATCHED THEN
      INSERT (extraido_de, transaction_key, comercio, categoria, tipo_movimiento, detalles, updated_at, updated_by)
      VALUES (s.source, s.transaction_key, @merchant, @category, @type, @note, CURRENT_TIMESTAMP(), 'web')
    """


def revert_query(project: str, dataset: str) -> str:
    """Back to what was read from the source. Notes are kept."""
    return f"""
    MERGE {_table(project, dataset)} AS t
    USING {_PICKED} AS s
    ON t.extraido_de = s.source AND t.transaction_key = s.transaction_key
    WHEN MATCHED THEN UPDATE SET comercio = NULL, categoria = NULL, tipo_movimiento = NULL,
      updated_at = CURRENT_TIMESTAMP(), updated_by = 'web'
    """
