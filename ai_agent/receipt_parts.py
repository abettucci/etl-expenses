"""Rules for receipts read from one or more photos. Pure functions, no cloud calls.

Only the first photo of a long ticket carries the header, so merchant and date are
taken from whichever photo has them. A value the model could not really read is
dropped here instead of reaching BigQuery.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any

MAX_AGE_DAYS = 400
_PLACEHOLDER_MERCHANTS = {
    "", "null", "none", "desconocido", "comercio", "supermercado", "nombre del comercio",
    "nombre del comercio/supermercado", "nombre del comercio si es visible", "comercio desconocido",
}
_HEADER_FIELDS = ("merchant_name", "merchant_address", "transaction_date", "transaction_time", "payment_method", "currency")


def valid_date(value: Any, *, today: date) -> str | None:
    """YYYY-MM-DD if the date is plausible for a purchase being uploaded now, else None."""
    try:
        parsed = date.fromisoformat(str(value or "").strip()[:10])
    except ValueError:
        return None
    if parsed > today + timedelta(days=1) or parsed < today - timedelta(days=MAX_AGE_DAYS):
        return None
    return parsed.isoformat()


def clean(data: dict, *, today: date) -> dict:
    result = dict(data or {})
    merchant = str(result.get("merchant_name") or "").strip()
    result["merchant_name"] = None if merchant.lower() in _PLACEHOLDER_MERCHANTS else merchant
    result["transaction_date"] = valid_date(result.get("transaction_date"), today=today)
    if not result["transaction_date"]:
        result["transaction_time"] = None
    result["line_items"] = [item for item in result.get("line_items") or [] if isinstance(item, dict)]
    return result


def _item_key(item: dict) -> tuple:
    price = item.get("item_total_price")
    return (" ".join(str(item.get("item_name") or "").lower().split()),
            round(price, 2) if isinstance(price, (int, float)) else price)


def _without_overlap(previous: list, new: list) -> list:
    """Photos of a long ticket usually repeat the last lines. Drop only that repeated run;
    identical products bought twice stay."""
    for size in range(min(len(previous), len(new)), 0, -1):
        if [_item_key(i) for i in previous[-size:]] == [_item_key(i) for i in new[:size]]:
            return new[size:]
    return new


def add_photo(ticket: dict | None, photo: dict) -> dict:
    """Adds one (cleaned) photo to the ticket being built."""
    if not ticket:
        return dict(photo)
    merged = dict(ticket)
    for field in _HEADER_FIELDS:
        if not merged.get(field) and photo.get(field):
            merged[field] = photo[field]
    previous = list(merged.get("line_items") or [])
    merged["line_items"] = previous + _without_overlap(previous, list(photo.get("line_items") or []))
    if photo.get("total_amount"):  # The printed total is at the end of the ticket.
        merged["total_amount"] = photo["total_amount"]
    return merged


def finish(ticket: dict, *, today: date) -> tuple[dict, bool]:
    """Final values before loading. Returns (ticket, date_was_assumed)."""
    result = clean(ticket, today=today)
    assumed = not result["transaction_date"]
    if assumed:
        result["transaction_date"] = today.isoformat()
    if not result.get("total_amount"):
        prices = [i.get("item_total_price") or i.get("item_unit_price") for i in result["line_items"]]
        total = round(sum(p for p in prices if isinstance(p, (int, float))), 2)
        result["total_amount"] = total or None
    return result, assumed
