"""One-off recovery of emails missed while Gmail ingestion was down.

Run by a direct invocation: {"action": "recover", "since": {...}, "load": false}.
With load=false it only counts. Everything it needs from AWS and Google is passed
in, so the rules can be tested without either.
"""
from __future__ import annotations

import re
from typing import Any, Callable

KINDS = ('bank_payments', 'bank_transfers', 'carrefour_data', 'mp_transfer_data')
# Tables whose key is the Gmail message id, so what is already loaded can be recognised.
ID_COLUMNS = {'bank_payments': 'MESSAGE_ID', 'mp_transfer_data': 'message_id'}


def classify(sender: str, subject: str, rules: dict[str, Any]) -> str | None:
    if rules['bank_sender'] in sender:
        if rules['bank_transfer'] in subject:
            return 'bank_transfers'
        if any(word in subject for word in rules['bank_payments']):
            return 'bank_payments'
    if sender in rules['market_senders'] and rules['market_subject'] in subject:
        return 'carrefour_data'
    if sender in rules['mp_senders'] and rules['mp_transfer'] in subject:
        return 'mp_transfer_data'
    return None


def search_query(kind: str, since: str, rules: dict[str, Any]) -> str:
    senders = {'bank_payments': [rules['bank_sender']], 'bank_transfers': [rules['bank_sender']],
               'carrefour_data': rules['market_senders'], 'mp_transfer_data': rules['mp_senders']}[kind]
    return f"from:({' OR '.join(senders)}) after:{since}"


def sender_address(raw: str) -> str:
    match = re.search(r'<([^>]+)>', raw or '')
    return match.group(1) if match else (raw or '').strip()


def validate_since(since: Any) -> dict[str, str]:
    if not isinstance(since, dict) or not since or set(since) - set(KINDS):
        raise ValueError(f'since debe indicar una fecha por tipo: {", ".join(KINDS)}')
    for value in since.values():
        if not re.fullmatch(r'20\d{2}/\d{2}/\d{2}', str(value)):
            raise ValueError('las fechas van como AAAA/MM/DD')
    return dict(since)


def run(*, since: dict[str, str], load: bool, rules: dict[str, Any], list_ids: Callable[[str], list[str]],
        read: Callable[[str], dict | None], loaded_ids: Callable[[str, str], set],
        is_done: Callable[[str], bool], process: Callable[[str, dict], bool], mark_done: Callable[[str], None],
        has_time: Callable[[], bool]) -> dict[str, Any]:
    """process() returns True once the email is in the warehouse."""
    report = {kind: {'found': 0, 'already_loaded': 0, 'pending': 0, 'loaded': 0, 'failed': 0} for kind in since}
    stopped = False
    for kind, start in validate_since(since).items():
        existing = loaded_ids(kind, ID_COLUMNS[kind]) if kind in ID_COLUMNS else set()
        for message_id in list_ids(search_query(kind, start, rules)):
            mail = read(message_id)
            if not mail or classify(sender_address(mail.get('sender', '')), mail.get('subject', ''), rules) != kind:
                continue
            row = report[kind]
            row['found'] += 1
            if message_id in existing or is_done(message_id):
                row['already_loaded'] += 1
            elif not load or stopped or not has_time():
                row['pending'] += 1
                stopped = stopped or load
            elif process(kind, mail):
                mark_done(message_id)
                row['loaded'] += 1
            else:
                row['failed'] += 1
    return {'load': load, 'complete': load and not stopped, 'kinds': report}
