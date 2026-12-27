"""Authenticated API for Divi's collaborative expenses and birthday gifts.

It deliberately uses a transactional DynamoDB store rather than BigQuery: the
ETL warehouse remains analytical and never becomes a source of multi-tenant
application permissions.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import io
import json
import os
import re
import secrets
import time
import uuid
from urllib.parse import urlencode
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import boto3
import requests
from boto3.dynamodb.conditions import Attr, Key
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import ClientError
from botocore.config import Config

from domain import allocations_from_items, expense_allocations, group_balances, money, normalize_payers, parse_amount_text, replace_ledger_user_id, simplify_debts
from forecast import build_monthly_forecast, expense_days_query, monthly_expenses_query, payment_days_query
from finance_balance import bank_income_by_month, bank_income_query, build_balance, build_gmail_balance, save_income
from finance_balance import require_finance_owner
from personal_workspace import overview as workspace_overview, question_body
import user_integrations
from insights import build_insights
import data_explorer
import fx as fx_rates
import alert_settings
import period_comparisons
import salary_analysis
import inflation as inflation_rates
import payslip
import income_entries
import balanz
import corrections
from forecast import payment_methods_query
from forecast import DETAIL_LIMIT, breakdown_by_source, expense_detail_query, source_label
from merchant_mappings import (
    FLOW_LABELS,
    SUPPORTED_FLOWS,
    category_hint_for_place,
    normalize_merchant,
    suggest_existing_mapping,
    validate_mapping_payload,
)

TABLE_NAME = os.environ["APP_TABLE"]
CONNECTIONS_TABLE_NAME = os.environ.get('CONNECTIONS_TABLE', '').strip()
FRONTEND_ORIGIN = os.environ.get("FRONTEND_ORIGIN", "http://localhost:5173")
MP_WEBHOOK_BASE_URL = os.environ.get("MP_WEBHOOK_BASE_URL", "")
FORECAST_ENABLED = os.environ.get("FINANCE_FORECAST_ENABLED", "false").lower() == "true"
FORECAST_OWNER_SUB = os.environ.get("FINANCE_FORECAST_OWNER_SUB", "").strip()
FORECAST_GCP_SECRET_ID = os.environ.get("FINANCE_FORECAST_GCP_SECRET_ID", "gcp_sa_api_credentials").strip()
FORECAST_GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "").strip()
FORECAST_BQ_DATASET = os.environ.get("BQ_DATASET_PROD", "PRD").strip()
FORECAST_BQ_LOCATION = os.environ.get("BQ_LOCATION", "US").strip()
FORECAST_GASTOS_VIEW = os.environ.get("FINANCE_FORECAST_GASTOS_VIEW", "gastos_totales").strip()
FORECAST_MAPPING_TABLE = os.environ.get("FINANCE_FORECAST_MAPPING_TABLE", "dim_comercio_mapping").strip()
MERCHANT_MAPPING_ENABLED = os.environ.get("FINANCE_MERCHANT_MAPPING_ENABLED", "false").lower() == "true"
MERCHANT_MAPPING_OWNER_SUB = os.environ.get("FINANCE_MERCHANT_MAPPING_OWNER_SUB", "").strip()
MERCHANT_MAPPING_REVIEW_TABLE = os.environ.get("FINANCE_MERCHANT_MAPPING_REVIEW_TABLE", "comercio_mapping_review_queue").strip()
MERCHANT_MAPPING_UNMAPPED_TABLE = os.environ.get("FINANCE_MERCHANT_MAPPING_UNMAPPED_TABLE", "comercio_unmapped_queue").strip()
MERCHANT_PLACES_ENABLED = os.environ.get("MERCHANT_PLACES_ENABLED", "false").lower() == "true"
GOOGLE_PLACES_API_KEY = os.environ.get("GOOGLE_PLACES_API_KEY", "").strip()

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)
connections_table = dynamodb.Table(CONNECTIONS_TABLE_NAME) if CONNECTIONS_TABLE_NAME else None


def payment_secrets() -> dict[str, str]:
    """Load provider credentials once; no token is put in Lambda environment."""
    secret_arn = os.environ.get("MP_SECRET_ARN", "")
    if secret_arn:
        raw = boto3.client("secretsmanager").get_secret_value(SecretId=secret_arn)["SecretString"]
        return json.loads(raw)
    # Local unit tests and explicit developer environments may use these values.
    return {"access_token": os.environ.get("MP_ACCESS_TOKEN", ""), "webhook_secret": os.environ.get("MP_WEBHOOK_SECRET", ""), "premium_plan_id": os.environ.get("MP_PREMIUM_PLAN_ID", ""), "oauth_client_id": os.environ.get("MP_OAUTH_CLIENT_ID", ""), "oauth_client_secret": os.environ.get("MP_OAUTH_CLIENT_SECRET", ""), "oauth_redirect_uri": os.environ.get("MP_OAUTH_REDIRECT_URI", "")}


MP = payment_secrets()
MP_ACCESS_TOKEN = MP.get("access_token", "")
MP_WEBHOOK_SECRET = MP.get("webhook_secret", "")
MP_PREMIUM_PLAN_ID = MP.get("premium_plan_id", "")
MP_OAUTH_CLIENT_ID = MP.get("oauth_client_id", "")
MP_OAUTH_CLIENT_SECRET = MP.get("oauth_client_secret", "")
MP_OAUTH_REDIRECT_URI = MP.get("oauth_redirect_uri", "")


class ApiError(Exception):
    def __init__(self, status: int, message: str):
        self.status, self.message = status, message


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def json_decimal(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {key: json_decimal(item) for key, item in value.items()}
    if isinstance(value, list):
        return [json_decimal(item) for item in value]
    return value


def response(status: int, body: Any) -> dict[str, Any]:
    return {"statusCode": status, "headers": {"content-type": "application/json", "access-control-allow-origin": FRONTEND_ORIGIN, "access-control-allow-headers": "authorization,content-type", "access-control-allow-methods": "GET,POST,PATCH,PUT,DELETE,OPTIONS"}, "body": json.dumps(json_decimal(body), ensure_ascii=False)}


def parse_body(event: dict[str, Any]) -> dict[str, Any]:
    raw = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        raw = base64.b64decode(raw).decode("utf-8")
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ApiError(400, "JSON inválido") from exc
    if not isinstance(parsed, dict):
        raise ApiError(400, "El cuerpo debe ser un objeto JSON")
    return parsed


def principal(event: dict[str, Any]) -> dict[str, str]:
    claims = event.get("requestContext", {}).get("authorizer", {}).get("jwt", {}).get("claims", {})
    user_id = claims.get("sub")
    if not user_id:
        raise ApiError(401, "Sesión requerida")
    return {"user_id": user_id, "email": claims.get("email", ""), "name": claims.get("name") or claims.get("cognito:username") or "Usuario"}


def get_item(pk: str, sk: str, required: bool = True) -> dict[str, Any] | None:
    item = table.get_item(Key={"pk": pk, "sk": sk}).get("Item")
    if required and not item:
        raise ApiError(404, "No encontrado")
    return item


def assert_member(group_id: str, user_id: str) -> dict[str, Any]:
    member = get_item(f"GROUP#{group_id}", f"MEMBER#{user_id}")
    if not member.get("active", True):
        raise ApiError(403, "No pertenecés a este grupo")
    return member


def put_audit(user_id: str, action: str, target: str) -> None:
    table.put_item(Item={"pk": f"USER#{user_id}", "sk": f"AUDIT#{now()}#{uuid.uuid4().hex[:8]}", "action": action, "target": target, "created_at": now(), "ttl": int(time.time()) + 31536000})


def ensure_profile(identity: dict[str, str]) -> dict[str, Any]:
    profile = get_item(f"USER#{identity['user_id']}", "PROFILE", required=False)
    if profile:
        return profile
    profile = {"pk": f"USER#{identity['user_id']}", "sk": "PROFILE", "user_id": identity["user_id"], "email": identity["email"], "display_name": identity["name"], "created_at": now()}
    try:
        table.put_item(Item=profile, ConditionExpression="attribute_not_exists(pk)")
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
    return get_item(f"USER#{identity['user_id']}", "PROFILE")


def finance_owner_config() -> tuple[bool, str]:
    """Resolve the sole warehouse owner, including a verified Telegram pairing."""
    if FORECAST_OWNER_SUB:
        return FORECAST_ENABLED, FORECAST_OWNER_SUB
    item = table.get_item(Key={'pk': 'FINANCE_SOURCE#PRIMARY', 'sk': 'OWNER'}, ConsistentRead=True).get('Item') or {}
    owner = item.get('user_id', '')
    return bool(isinstance(owner, str) and owner), owner if isinstance(owner, str) else ''


def create_finance_link(identity: dict[str, str], payload: dict) -> dict:
    if payload:
        raise ApiError(400, 'No se necesitan datos adicionales para vincular el historial')
    _, owner = finance_owner_config()
    if owner:
        raise ApiError(409, 'Este historial ya está vinculado a una cuenta')
    code = secrets.token_hex(24).upper()
    digest = hashlib.sha256(code.encode('ascii')).hexdigest()
    table.put_item(Item={'pk': f'FINANCE_LINK#{digest}', 'sk': 'META',
                         'user_id': identity['user_id'], 'ttl': int(time.time()) + 900},
                   ConditionExpression='attribute_not_exists(pk)')
    return {'code': code, 'expires_in_minutes': 15}


def _forecast_lookback_months() -> int:
    try:
        months = int(os.environ.get("FINANCE_FORECAST_LOOKBACK_MONTHS", "6"))
    except ValueError as exc:
        raise ApiError(503, "La configuración del panorama financiero es inválida") from exc
    if not 3 <= months <= 12:
        raise ApiError(503, "La configuración del panorama financiero es inválida")
    return months


def _forecast_bigquery_client():
    """Create a read-only reporting client only after the endpoint is requested."""
    if not FORECAST_GCP_SECRET_ID or not FORECAST_GCP_PROJECT_ID:
        raise ApiError(503, "El panorama financiero todavía no está conectado")
    try:
        from google.cloud import bigquery
        from google.oauth2 import service_account

        secret = boto3.client("secretsmanager").get_secret_value(
            SecretId=FORECAST_GCP_SECRET_ID
        )["SecretString"]
        credentials = service_account.Credentials.from_service_account_info(
            json.loads(secret),
            scopes=["https://www.googleapis.com/auth/bigquery"],
        )
        return bigquery.Client(
            project=FORECAST_GCP_PROJECT_ID,
            credentials=credentials,
            location=FORECAST_BQ_LOCATION,
        ), bigquery
    except ApiError:
        raise
    except Exception as exc:
        print(f"forecast_bigquery_client_failed: {type(exc).__name__}")
        raise ApiError(503, "El panorama financiero todavía no está disponible") from exc


def finance_forecast(identity: dict[str, str]) -> dict[str, Any]:
    """Return an aggregate cash-flow forecast for the explicitly linked owner.

    Divi has no general ETL-to-Cognito identity mapping yet. Until it does,
    serving warehouse history to arbitrary authenticated accounts would be an
    access-control bug. The route is therefore opt-in and constrained to one
    configured Cognito subject.
    """
    enabled, owner_sub = finance_owner_config()
    if not enabled or not owner_sub:
        raise ApiError(503, "El panorama financiero todavía no está conectado")
    if not hmac.compare_digest(identity["user_id"], owner_sub):
        raise ApiError(403, "Tu cuenta todavía no tiene una fuente financiera vinculada")

    client, bigquery = _forecast_bigquery_client()
    lookback_months = _forecast_lookback_months()
    today = datetime.now(ZoneInfo("America/Argentina/Buenos_Aires")).date()
    history_start = date(today.year, today.month, 1)
    for _ in range(lookback_months):
        history_start = date(
            history_start.year - (history_start.month == 1),
            12 if history_start.month == 1 else history_start.month - 1,
            1,
        )

    try:
        gastos_schema = {
            field.name.lower()
            for field in client.get_table(
                f"{FORECAST_GCP_PROJECT_ID}.{FORECAST_BQ_DATASET}.{FORECAST_GASTOS_VIEW}"
            ).schema
        }
        required_columns = {"fecha", "comercio", "categoria", "monto_total", "divisa", "extraido_de"}
        if not required_columns.issubset(gastos_schema):
            raise ValueError("gastos view lacks forecast columns")
        try:
            mapping_schema = {
                field.name.lower()
                for field in client.get_table(
                    f"{FORECAST_GCP_PROJECT_ID}.{FORECAST_BQ_DATASET}.{FORECAST_MAPPING_TABLE}"
                ).schema
            }
        except Exception as exc:
            print(f"forecast_mapping_schema_unavailable: {type(exc).__name__}")
            mapping_schema = set()
        use_mapping = {"flow", "comercio_raw", "comercio_depurado", "categoria", "activo"}.issubset(mapping_schema)
        rows, fx_meta = _expense_months(client, bigquery, history_start, today, use_mapping=use_mapping)
    except ApiError:
        raise
    except Exception as exc:
        print(f"forecast_query_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos calcular el panorama financiero ahora") from exc

    result = build_monthly_forecast(rows, as_of=today, lookback_months=lookback_months)
    result["mode"] = "live"
    result["data_source"] = "etl_aggregated_read_only"
    result["fx"] = fx_meta
    put_audit(identity["user_id"], "finance.forecast.read", result["period"]["forecast_month"])
    return result


def _fx_series() -> list:
    try:
        return fx_rates.official_series()
    except fx_rates.FxError as exc:
        print(f"fx_unavailable: {exc}")
        raise ApiError(503, "No pudimos obtener el dólar oficial para convertir los gastos en dólares ahora") from exc


def _month_start(day: date) -> date:
    return date(day.year, day.month, 1)


def _expense_months(client, bigquery, start: date, end: date, *, use_mapping: bool) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Monthly ARS expenses by merchant and category. USD rows are converted with each day's official rate."""
    sql = expense_days_query(project_id=FORECAST_GCP_PROJECT_ID, dataset=FORECAST_BQ_DATASET,
                             gastos_view=FORECAST_GASTOS_VIEW, mapping_table=FORECAST_MAPPING_TABLE, use_mapping=use_mapping)
    rows = [dict(row.items()) for row in client.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("start_date", "DATE", start),
        bigquery.ScalarQueryParameter("end_date", "DATE", end),
    ], use_query_cache=True)).result()]
    converted = fx_rates.convert_rows(rows, _fx_series(), day_key="expense_date", currency_key="divisa", amount_key="amount")
    monthly: dict[tuple, float] = {}
    for row in converted["rows"]:
        key = (_month_start(row["expense_date"]), row["merchant"], row["category"])
        monthly[key] = monthly.get(key, 0.0) + row["amount_ars"]
    out = [{"month_start": m, "merchant": mer, "category": cat, "amount": round(a, 2)} for (m, mer, cat), a in monthly.items()]
    meta = {"usd_converted_ars": converted["usd_converted_ars"], "quotes_used": converted["quotes_used"],
            "skipped_currencies": converted["skipped"], "source": converted["source"]}
    return out, meta


def _monthly_expense_rows(client, bigquery, start: date, end: date) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Monthly expenses by merchant and category, read-only, from the ETL view."""
    gastos_schema = {
        field.name.lower()
        for field in client.get_table(
            f"{FORECAST_GCP_PROJECT_ID}.{FORECAST_BQ_DATASET}.{FORECAST_GASTOS_VIEW}"
        ).schema
    }
    required_columns = {"fecha", "comercio", "categoria", "monto_total", "divisa", "extraido_de"}
    if not required_columns.issubset(gastos_schema):
        raise ValueError("gastos view lacks insight columns")
    try:
        mapping_schema = {
            field.name.lower()
            for field in client.get_table(
                f"{FORECAST_GCP_PROJECT_ID}.{FORECAST_BQ_DATASET}.{FORECAST_MAPPING_TABLE}"
            ).schema
        }
    except Exception as exc:
        print(f"insights_mapping_schema_unavailable: {type(exc).__name__}")
        mapping_schema = set()
    use_mapping = {"flow", "comercio_raw", "comercio_depurado", "categoria", "activo"}.issubset(mapping_schema)
    return _expense_months(client, bigquery, start, end, use_mapping=use_mapping)


def _months_back(month: date, count: int) -> date:
    year, index = divmod(month.year * 12 + month.month - 1 - count, 12)
    return date(year, index + 1, 1)


def _selected_period(params: dict[str, Any] | None, today: date) -> tuple[date, date] | None:
    """?from=YYYY-MM&to=YYYY-MM chosen on screen. None keeps the default view."""
    params = params or {}
    raw_from, raw_to = str(params.get("from") or ""), str(params.get("to") or "")
    if not raw_from and not raw_to:
        return None
    if not all(re.fullmatch(r"20\d{2}-(0[1-9]|1[0-2])", value) for value in (raw_from, raw_to)):
        raise ApiError(400, "El período no es válido")
    first = date(int(raw_from[:4]), int(raw_from[5:]), 1)
    last = date(int(raw_to[:4]), int(raw_to[5:]), 1)
    if first > last or last > date(today.year, today.month, 1) or first < _months_back(last, 23):
        raise ApiError(400, "Elegí un período de hasta 24 meses que no sea futuro")
    return first, last


def _period_end(period: tuple[date, date] | None, today: date) -> date:
    if period is None:
        return today
    return min(today, _months_back(period[1], -1) - timedelta(days=1))


def finance_insights(identity: dict[str, str], params: dict[str, Any] | None = None) -> dict[str, Any]:
    """Spending analysis and month-over-month variations for the linked owner."""
    enabled, owner_sub = finance_owner_config()
    if not enabled or not owner_sub:
        raise ApiError(503, "El análisis financiero todavía no está conectado")
    if not hmac.compare_digest(identity["user_id"], owner_sub):
        raise ApiError(403, "Tu cuenta todavía no tiene una fuente financiera vinculada")

    client, bigquery = _forecast_bigquery_client()
    today = datetime.now(ZoneInfo("America/Argentina/Buenos_Aires")).date()
    period = _selected_period(params, today)
    start = _months_back(date(today.year, today.month, 1), 7)
    if period:
        length = (period[1].year - period[0].year) * 12 + period[1].month - period[0].month + 1
        start = min(start, _months_back(period[0], max(length, 6)))
    try:
        rows, fx_meta = _monthly_expense_rows(client, bigquery, start, today)
    except ApiError:
        raise
    except Exception as exc:
        print(f"insights_query_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos calcular el análisis de gastos ahora") from exc

    result = build_insights(rows, as_of=today, period=period)
    result["data_source"] = "etl_aggregated_read_only"
    result["fx"] = fx_meta
    put_audit(identity["user_id"], "finance.insights.read", result["as_of"])
    return result


ALERT_VARIATION_PERCENT_DEFAULT = float(os.environ.get("ALERT_VARIATION_PERCENT", "10"))
ALERT_VARIATION_ARS_DEFAULT = float(os.environ.get("ALERT_VARIATION_ARS", "5000"))


DATA_MAX_BYTES = 200 * 1024 * 1024  # per-query billing cap for the data explorer


def alert_settings_get(identity: dict[str, str]) -> dict[str, Any]:
    client, bigquery = _owner_bigquery(identity)
    try:
        rows = _run_bigquery(client, bigquery, alert_settings.read_thresholds_sql(
            FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET))
    except Exception as exc:
        print(f"alert_settings_read_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos leer los umbrales de alerta") from exc
    row = rows[0] if rows else None
    try:
        prefs = table.get_item(Key={"pk": alert_settings.PREFS_PK, "sk": alert_settings.PREFS_SK}, ConsistentRead=True).get("Item")
    except Exception as exc:
        print(f"alert_channels_read_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos leer los canales de alerta") from exc
    thresholds = alert_settings.thresholds_from_row(row, (ALERT_VARIATION_PERCENT_DEFAULT, ALERT_VARIATION_ARS_DEFAULT))
    return {
        "thresholds": thresholds,
        "updated_at": jsonable_value(row.get("updated_at")) if row else None,
        "updated_by": row.get("updated_by") if row else None,
        "channels": alert_settings.channels_from_item(prefs),
        "whatsapp_sender_available": False,
    }


def alert_settings_put(identity: dict[str, str], payload: Any) -> dict[str, Any]:
    try:
        update = alert_settings.validate_update(payload)
    except ValueError as exc:
        raise ApiError(400, str(exc)) from exc
    client, bigquery = _owner_bigquery(identity)
    try:
        _run_bigquery(client, bigquery, alert_settings.upsert_thresholds_sql(FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET), [
            ("percent", "FLOAT64", update["percent_threshold"]),
            ("absolute", "FLOAT64", update["absolute_threshold"]),
            ("updated_by", "STRING", f"web:{identity['user_id']}"),
        ])
        table.put_item(Item={
            "pk": alert_settings.PREFS_PK, "sk": alert_settings.PREFS_SK,
            "telegram_enabled": update["channels"]["telegram"],
            "whatsapp_enabled": update["channels"]["whatsapp"],
            "updated_by": identity["user_id"], "updated_at": now(),
        })
    except ApiError:
        raise
    except Exception as exc:
        print(f"alert_settings_save_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos guardar la configuración de alertas") from exc
    put_audit(identity["user_id"], "alerts.settings.updated", "variation")
    return alert_settings_get(identity)


def jsonable_value(value: Any) -> Any:
    return value.isoformat() if hasattr(value, "isoformat") else value


def _owner_bigquery(identity: dict[str, str]):
    enabled, owner_sub = finance_owner_config()
    if not enabled or not owner_sub:
        raise ApiError(503, "Los datos financieros todavía no están conectados")
    if not hmac.compare_digest(identity["user_id"], owner_sub):
        raise ApiError(403, "Tu cuenta todavía no tiene una fuente financiera vinculada")
    return _forecast_bigquery_client()


def _run_bigquery(client, bigquery, sql: str, params=()) -> list[dict[str, Any]]:
    config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ArrayQueryParameter(name, kind[6:-1], value) if kind.startswith("ARRAY<")
                          else bigquery.ScalarQueryParameter(name, kind, value) for name, kind, value in params],
        use_query_cache=True, maximum_bytes_billed=DATA_MAX_BYTES)
    return [dict(row.items()) for row in client.query(sql, job_config=config).result()]


def _shape(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return data_explorer.shape_rows(rows, list(rows[0].keys()) if rows else [])


def _data_call(identity: dict[str, str], action: str, build):
    """Owner-only, read-only BigQuery access with errors that never leak internals."""
    client, bigquery = _owner_bigquery(identity)
    try:
        result = build(client, bigquery)
    except ApiError:
        raise
    except ValueError as exc:
        raise ApiError(400, str(exc)) from exc
    except Exception as exc:
        print(f"finance_data_{action}_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos leer tus datos de BigQuery ahora") from exc
    put_audit(identity["user_id"], f"finance.data.{action}", action)
    return result


def finance_data_sources(identity: dict[str, str]) -> dict[str, Any]:
    def build(client, bigquery):
        rows = _run_bigquery(client, bigquery, data_explorer.sources_query(
            FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET, FORECAST_GASTOS_VIEW))
        categories = _run_bigquery(client, bigquery, data_explorer.facets_query(
            FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET, FORECAST_GASTOS_VIEW))
        result = data_explorer.summarize_sources(rows)
        daily = _run_bigquery(client, bigquery, data_explorer.sources_daily_query(
            FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET, FORECAST_GASTOS_VIEW))
        converted = fx_rates.convert_rows(daily, _fx_series(), day_key="day", currency_key="currency", amount_key="amount")
        ars_by_source: dict[str, float] = {}
        for row in converted["rows"]:
            ars_by_source[str(row["source"])] = ars_by_source.get(str(row["source"]), 0.0) + row["amount_ars"]
        for entry in result["sources"]:
            entry["ars_equivalent"] = round(ars_by_source.get(entry["source"], 0.0), 2)
        result["fx"] = {"usd_converted_ars": converted["usd_converted_ars"], "quotes_used": converted["quotes_used"],
                        "skipped_currencies": converted["skipped"], "source": converted["source"]}
        result["categories"] = [{"name": row["category"], "rows": int(row["rows_n"])} for row in categories]
        result["dataset"], result["view"] = FORECAST_BQ_DATASET, FORECAST_GASTOS_VIEW
        return result
    return _data_call(identity, "sources", build)


def finance_data_files(identity: dict[str, str]) -> dict[str, Any]:
    def build(client, bigquery):
        out: dict[str, Any] = {"errors": []}
        for name, sql in data_explorer.files_queries(FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET).items():
            try:
                out[name] = _shape(_run_bigquery(client, bigquery, sql))
            except Exception as exc:
                print(f"finance_data_files_{name}_failed: {type(exc).__name__}")
                out[name] = []
                out["errors"].append(name)
        summary = out.pop("batches_summary", [])
        out["batches"] = {"summary": summary[0] if summary else None, "items": out.get("batches", [])}
        return out
    return _data_call(identity, "files", build)


def _catalog(client, bigquery) -> list[dict[str, Any]]:
    queries = data_explorer.catalog_queries(FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET)
    return data_explorer.build_catalog(_run_bigquery(client, bigquery, queries["objects"]),
                                       _run_bigquery(client, bigquery, queries["columns"]))


def finance_data_catalog(identity: dict[str, str]) -> dict[str, Any]:
    def build(client, bigquery):
        return {"project": FORECAST_GCP_PROJECT_ID, "dataset": FORECAST_BQ_DATASET,
                "objects": _catalog(client, bigquery)}
    return _data_call(identity, "catalog", build)


def finance_data_transactions(identity: dict[str, str], params: dict[str, Any]) -> dict[str, Any]:
    def build(client, bigquery):
        filters = data_explorer.parse_transaction_params(params)
        try:
            series = fx_rates.official_series()
        except fx_rates.FxError as exc:
            print(f"movements_fx_unavailable: {exc}")
            series = []  # The movements still load; dollar rows just have no peso equivalent.
        today = datetime.now(ZoneInfo("America/Argentina/Buenos_Aires")).date()
        sql, query_params = data_explorer.transactions_query(
            FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET, FORECAST_GASTOS_VIEW, filters,
            rates=fx_rates.daily_rates(series, until=today))
        rows = _run_bigquery(client, bigquery, sql, query_params)
        total = int(rows[0]["_total"]) if rows else (0 if filters["offset"] == 0 else None)
        return {"columns": data_explorer.TX_COLUMNS, "rows": data_explorer.shape_rows(rows, data_explorer.TX_COLUMNS),
                "total": total, "limit": filters["limit"], "offset": filters["offset"],
                "sort": filters["sort"], "dir": filters["dir"]}
    return _data_call(identity, "transactions", build)


def finance_data_preview(identity: dict[str, str], params: dict[str, Any]) -> dict[str, Any]:
    def build(client, bigquery):
        catalog = _catalog(client, bigquery)
        request = data_explorer.parse_preview_params(params, catalog)
        sql, query_params = data_explorer.preview_query(FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET, request)
        rows = _run_bigquery(client, bigquery, sql, query_params)
        entry = next(item for item in catalog if item["name"] == request["name"])
        return {"name": request["name"], "type": entry["type"], "rows_total": entry["rows"], "columns": entry["columns"],
                "rows": data_explorer.shape_rows(rows, request["columns"]), "limit": request["limit"],
                "offset": request["offset"], "sort": request["sort"], "dir": request["dir"]}
    return _data_call(identity, "preview", build)


def finance_expense_detail(identity: dict[str, str], params: dict[str, Any] | None = None) -> dict[str, Any]:
    """The individual expenses behind a period's total, and how much came from each source."""
    client, bigquery = _owner_bigquery(identity)
    today = datetime.now(ZoneInfo("America/Argentina/Buenos_Aires")).date()
    period = _selected_period(params, today)
    if period is None:
        last = _months_back(date(today.year, today.month, 1), 1)
        period = (last, last)
    try:
        mapping_schema = {field.name.lower() for field in client.get_table(
            f"{FORECAST_GCP_PROJECT_ID}.{FORECAST_BQ_DATASET}.{FORECAST_MAPPING_TABLE}").schema}
        sql = expense_detail_query(
            project_id=FORECAST_GCP_PROJECT_ID, dataset=FORECAST_BQ_DATASET, gastos_view=FORECAST_GASTOS_VIEW,
            mapping_table=FORECAST_MAPPING_TABLE,
            use_mapping={"flow", "comercio_raw", "comercio_depurado", "categoria", "activo"}.issubset(mapping_schema))
        raw = _run_bigquery(client, bigquery, sql, [("start_date", "DATE", period[0]),
                                                    ("end_date", "DATE", _period_end(period, today))])
        converted = fx_rates.convert_rows(raw, _fx_series(), day_key="expense_date", currency_key="divisa", amount_key="amount")
    except ApiError:
        raise
    except Exception as exc:
        print(f"expense_detail_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos traer el detalle de los gastos ahora") from exc
    rows = [{"date": row["expense_date"].isoformat() if isinstance(row["expense_date"], date) else str(row["expense_date"])[:10],
             "merchant": row["merchant"], "category": row["category"], "currency": row["divisa"],
             "amount": round(float(row["amount"]), 2), "amount_ars": round(row["amount_ars"], 2),
             "source_label": source_label(row.get("source"), row.get("method")),
             "note": " · ".join(str(v).strip() for v in (row.get("product"), row.get("detail")) if v and str(v).strip())}
            for row in converted["rows"]]
    put_audit(identity["user_id"], "finance.expenses.detail", period[0].strftime("%Y-%m"))
    return {"from": period[0].strftime("%Y-%m"), "to": period[1].strftime("%Y-%m"), "rows": rows,
            "sources": breakdown_by_source(rows), "total_ars": round(sum(r["amount_ars"] for r in rows), 2),
            "truncated": len(raw) >= DETAIL_LIMIT}


def corrections_search(identity: dict[str, str], params: dict[str, Any]) -> dict[str, Any]:
    def build(client, bigquery):
        filters = corrections.parse_search(params)
        mapping_schema = {field.name.lower() for field in client.get_table(
            f"{FORECAST_GCP_PROJECT_ID}.{FORECAST_BQ_DATASET}.{FORECAST_MAPPING_TABLE}").schema}
        sql, query_params = corrections.search_query(
            project=FORECAST_GCP_PROJECT_ID, dataset=FORECAST_BQ_DATASET, view=FORECAST_GASTOS_VIEW,
            mapping_table=FORECAST_MAPPING_TABLE, filters=filters,
            use_mapping={"flow", "comercio_raw", "comercio_depurado", "categoria", "activo"}.issubset(mapping_schema))
        rows = _run_bigquery(client, bigquery, sql, query_params)
        return {"rows": [{"source": r["source"], "key": r["transaction_key"],
                          "date": r["day"].isoformat() if isinstance(r["day"], date) else str(r["day"] or "")[:10],
                          "merchant": r["merchant"], "raw_merchant": r["raw_merchant"], "category": r["category"],
                          "product": r["product"] or "", "note": r["note"] or "", "amount": float(r["amount"] or 0),
                          "currency": r["currency"], "type": r["kind"], "corrected": bool(r["corrected"]),
                          "gross": float(r["gross"]) if r.get("gross") is not None else None,
                          "reimbursed": float(r["reimbursed"]) if r.get("reimbursed") else 0.0} for r in rows],
                "total": int(rows[0]["total"]) if rows else 0, "offset": filters["offset"], "page": corrections.PAGE}
    return _data_call(identity, "corrections", build)


def corrections_save(identity: dict[str, str], payload: Any, *, revert: bool = False) -> dict[str, Any]:
    def build(client, bigquery):
        items = corrections.parse_items(payload)
        params = [("sources", "ARRAY<STRING>", [s for s, _ in items]), ("keys", "ARRAY<STRING>", [k for _, k in items])]
        if revert:
            sql = corrections.revert_query(FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET)
        else:
            changes = corrections.parse_changes(payload)
            params += [(name, "STRING", value) for name, value in changes.items()]
            sql = corrections.save_query(FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET)
        _run_bigquery(client, bigquery, sql, params)
        if not revert:
            # A name typed for the first time stays available for the next correction.
            for kind, field in (("merchant", "merchant"), ("category", "category")):
                if changes[field]:
                    try:
                        _saved_name_add(identity["user_id"], kind, changes[field])
                    except Exception as exc:
                        print(f"catalog_write_failed: {type(exc).__name__}")
        put_audit(identity["user_id"], "finance.corrections.reverted" if revert else "finance.corrections.saved", str(len(items)))
        return {"updated": len(items)}
    return _data_call(identity, "corrections_save", build)


def corrections_reimburse(identity: dict[str, str], payload: Any) -> dict[str, Any]:
    """Money that came back from an expense lowers that expense; it is not income."""
    def build(client, bigquery):
        source, key, amount, note = corrections.parse_reimbursement(payload)
        found = _run_bigquery(client, bigquery, corrections.gross_query(FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET, FORECAST_GASTOS_VIEW),
                              [("source", "STRING", source), ("key", "STRING", key)])
        info = found[0] if found else {}
        gross = float(info["gross"]) if info.get("gross") is not None else None
        if gross is None or not int(info.get("lines") or 0):
            raise ApiError(404, "No encontramos ese gasto")
        if int(info["lines"]) != 1:
            raise ApiError(400, "Ese movimiento tiene varias líneas y no se puede netear en conjunto")
        if amount > gross:
            raise ApiError(400, "Lo que te devolvieron no puede superar el gasto")
        _run_bigquery(client, bigquery, corrections.reimbursement_query(FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET),
                      [("source", "STRING", source), ("key", "STRING", key), ("amount", "FLOAT64", amount), ("note", "STRING", note)])
        put_audit(identity["user_id"], "finance.reimbursement.saved", source)
        return {"gross": gross, "reimbursed": amount, "net": round(gross - amount, 2), "currency": info.get("currency")}
    return _data_call(identity, "reimbursement", build)


def finance_comparisons(identity: dict[str, str], params: dict[str, Any] | None = None) -> dict[str, Any]:
    """Period comparisons by merchant and category, monthly evolution and payment-method share."""
    client, bigquery = _owner_bigquery(identity)
    today = datetime.now(ZoneInfo("America/Argentina/Buenos_Aires")).date()
    period = _selected_period(params, today)
    end = _period_end(period, today)
    start = _months_back(date(end.year, end.month, 1), 12)
    selected = None
    if period:
        start = min(start, _months_back(period[0], 6))
        selected = [m for m in (_months_back(period[1], i) for i in range(24)) if m >= period[0]]
    try:
        expense_rows, fx_meta = _monthly_expense_rows(client, bigquery, start, end)
        gastos_schema = {
            field.name.lower()
            for field in client.get_table(f"{FORECAST_GCP_PROJECT_ID}.{FORECAST_BQ_DATASET}.{FORECAST_GASTOS_VIEW}").schema
        }
        mapping_schema = {
            field.name.lower()
            for field in client.get_table(f"{FORECAST_GCP_PROJECT_ID}.{FORECAST_BQ_DATASET}.{FORECAST_MAPPING_TABLE}").schema
        }
        payment_sql = payment_days_query(
            project_id=FORECAST_GCP_PROJECT_ID, dataset=FORECAST_BQ_DATASET,
            gastos_view=FORECAST_GASTOS_VIEW, mapping_table=FORECAST_MAPPING_TABLE,
            use_mapping={"flow", "comercio_raw", "comercio_depurado", "categoria", "activo"}.issubset(mapping_schema))
        payment_days = [dict(row.items()) for row in client.query(payment_sql, job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("start_date", "DATE", start),
            bigquery.ScalarQueryParameter("end_date", "DATE", end),
        ], use_query_cache=True)).result()]
        converted_payments = fx_rates.convert_rows(payment_days, _fx_series(), day_key="expense_date", currency_key="divisa", amount_key="amount")
        by_method: dict[tuple, float] = {}
        for row in converted_payments["rows"]:
            key = (_month_start(row["expense_date"]), row["method"])
            by_method[key] = by_method.get(key, 0.0) + row["amount_ars"]
        payment_rows = [{"month_start": m, "method": method, "amount": round(amount, 2)} for (m, method), amount in by_method.items()]
    except ApiError:
        raise
    except Exception as exc:
        print(f"comparisons_query_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos calcular las comparaciones ahora") from exc
    result = {
        "comparisons": period_comparisons.compare_periods(expense_rows, as_of=end, selected=selected),
        "evolution": period_comparisons.evolution(expense_rows, as_of=end),
        "payment_methods": period_comparisons.payment_share(payment_rows, as_of=end, selected=selected),
        "currency": "ARS",
        "fx": fx_meta,
    }
    put_audit(identity["user_id"], "finance.comparisons.read", result["comparisons"]["partial_month"])
    return result


PAYSLIP_MAX_BYTES = 3 * 1024 * 1024
PAYSLIP_MAX_PAGES = 3


def _owner_only(identity: dict[str, str]) -> None:
    enabled, owner_sub = finance_owner_config()
    if not enabled or not owner_sub:
        raise ApiError(503, "Los recibos todavía no están habilitados")
    if not hmac.compare_digest(identity["user_id"], owner_sub):
        raise ApiError(403, "Esta sección está disponible para la cuenta dueña")


def _to_dynamo(value: Any) -> Any:
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {k: _to_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_dynamo(v) for v in value]
    return value


def _from_dynamo(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {k: _from_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_from_dynamo(v) for v in value]
    return value


def _payslip_items(identity: dict[str, str]) -> list[dict[str, Any]]:
    result = table.query(KeyConditionExpression=Key("pk").eq(f"USER#{identity['user_id']}") & Key("sk").begins_with("PAYSLIP#"),
                         ConsistentRead=True)
    return [_payslip_view(item) for item in result.get("Items", [])]


def _payslip_view(item: dict[str, Any]) -> dict[str, Any]:
    """Stored slip with its id and kind; older records have neither."""
    slip = _from_dynamo(item)
    slip["id"] = slip["sk"].split("#", 1)[1]
    slip["kind"] = slip.get("kind") or payslip.payslip_kind(slip.get("haberes") or [])
    return slip


def _pdf_text(value: Any) -> str:
    if not isinstance(value, str) or not value:
        raise ApiError(400, "Subí el archivo en PDF")
    try:
        raw = base64.b64decode(value, validate=True)
    except (ValueError, TypeError):
        raise ApiError(400, "El archivo no se pudo leer")
    if len(raw) > PAYSLIP_MAX_BYTES:
        raise ApiError(413, "El PDF supera 3 MB")
    if not raw.startswith(b"%PDF"):
        raise ApiError(400, "El archivo no es un PDF")
    try:
        from pypdf import PdfReader
        reader = PdfReader(io.BytesIO(raw))
        if len(reader.pages) > PAYSLIP_MAX_PAGES:
            raise ApiError(400, "El PDF tiene más páginas de las esperadas")
        return "\n".join(page.extract_text() or "" for page in reader.pages)
    except ApiError:
        raise
    except Exception as exc:
        print(f"income_pdf_read_failed: {type(exc).__name__}")
        raise ApiError(400, "No pude leer el texto del PDF") from exc


def _keep_older_extra(identity: dict[str, str], slip: dict[str, Any]) -> None:
    """A bonus saved under the month before this rule existed is moved aside, not overwritten."""
    if slip["kind"] != "regular":
        return
    key = {"pk": f"USER#{identity['user_id']}", "sk": f"PAYSLIP#{slip['period']}"}
    older = table.get_item(Key=key, ConsistentRead=True).get("Item")
    if not older or payslip.payslip_kind(older.get("haberes") or []) != "extra":
        return
    moved = payslip.payslip_id(slip["period"], "extra", str(older.get("fingerprint") or "anterior"))
    table.put_item(Item={**older, "sk": f"PAYSLIP#{moved}", "id": moved, "kind": "extra"})
    table.delete_item(Key=key)


def _store_payslip(identity: dict[str, str], text: str) -> dict[str, Any]:
    try:
        slip = payslip.parse_payslip(text)
    except payslip.PayslipError as exc:
        raise ApiError(400, str(exc)) from exc
    _keep_older_extra(identity, slip)
    # Only the parsed amounts and masked identifiers are stored. The PDF bytes and text are not.
    table.put_item(Item=_to_dynamo({
        "pk": f"USER#{identity['user_id']}", "sk": f"PAYSLIP#{slip['id']}", **slip,
        "uploaded_at": now(),
    }))
    put_audit(identity["user_id"], "finance.payslip.saved", slip["period"])
    return slip


def payslips_upload(identity: dict[str, str], payload: Any) -> dict[str, Any]:
    _owner_only(identity)
    _store_payslip(identity, _pdf_text(payload.get("pdf_base64") if isinstance(payload, dict) else None))
    return payslips_list(identity)


def _argentina_today():
    return datetime.now(ZoneInfo('America/Argentina/Buenos_Aires')).date()


def _income_table(identity: dict[str, str]):
    """Same account rule as the monthly total: the owner, or a user with Gmail connected."""
    enabled, owner_sub = finance_owner_config()
    if enabled and owner_sub and hmac.compare_digest(identity['user_id'], owner_sub):
        return table
    try:
        connected = connections_table is not None and bool(user_integrations._connection(connections_table, identity['user_id'], 'gmail').get('secret_arn'))
    except Exception as exc:
        print(f'income_connection_read_failed: {type(exc).__name__}')
        raise ApiError(503, 'No pudimos verificar tu cuenta ahora') from None
    if not connected:
        raise ApiError(403, 'Tu cuenta todavía no tiene una fuente financiera vinculada')
    return connections_table


def _income_rows(source, user_id: str, prefix: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    kwargs: dict[str, Any] = {'KeyConditionExpression': Key('pk').eq(f"USER#{user_id}") & Key('sk').begins_with(prefix),
                              'ConsistentRead': True}
    while True:
        result = source.query(**kwargs)
        items.extend(row for row in result.get('Items', []) if str(row.get('sk', '')).startswith(prefix))
        if 'LastEvaluatedKey' not in result:
            return items
        kwargs['ExclusiveStartKey'] = result['LastEvaluatedKey']


def _with_payslips(identity: dict[str, str], source, entries: list[dict[str, Any]], totals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Adds the payslips uploaded from the salary page. Only the owner has them."""
    if source is not table:
        return entries
    typed = {row['sk'].split('#', 1)[1] for row in totals}
    slips = _income_rows(table, identity['user_id'], 'PAYSLIP#')
    return entries + income_entries.payslip_incomes(slips, entries, typed, today=_argentina_today())


def income_list(identity: dict[str, str]) -> dict[str, Any]:
    source = _income_table(identity)
    try:
        entries = _income_rows(source, identity['user_id'], income_entries.PREFIX)
        totals = _income_rows(source, identity['user_id'], 'FINANCE_INCOME#')
        entries = _with_payslips(identity, source, entries, totals)
    except Exception as exc:
        print(f'income_read_failed: {type(exc).__name__}')
        raise ApiError(503, 'No pudimos leer tus ingresos ahora') from None
    return {
        'entries': sorted((income_entries.public(item) for item in entries), key=lambda e: e['date'], reverse=True),
        'monthly_totals': [{'month': row['sk'].split('#', 1)[1], 'amount': float(row['amount'])} for row in totals],
        'currency': 'ARS',
    }


def income_preview(identity: dict[str, str], payload: Any) -> dict[str, Any]:
    """Reads a PDF and proposes the fields. Nothing is stored until the person confirms."""
    _income_table(identity)
    text = _pdf_text(payload.get("file_base64") if isinstance(payload, dict) else None)
    try:
        slip = payslip.parse_payslip(text)
    except payslip.PayslipError:
        guess = income_entries.suggest_from_text(text, today=_argentina_today())
        return {'kind': 'receipt', 'draft': {**guess, 'type': 'payment', 'description': ''}}
    today = _argentina_today().isoformat()
    when = slip.get('pay_date') or f"{slip['period']}-28"
    return {'kind': 'payslip', 'draft': {'date': min(when, today), 'amount': f"{Decimal(str(slip['net'])):.2f}", 'type': 'salary',
                                         'description': f"Sueldo {slip['period_label']}"[:80]}}


def income_add(identity: dict[str, str], payload: Any) -> dict[str, Any]:
    source = _income_table(identity)
    try:
        entry = income_entries.validate(payload, today=_argentina_today())
    except ValueError as exc:
        raise ApiError(400, str(exc)) from None
    entry_id, origin = None, 'manual'
    if payload.get('payslip_base64'):
        _owner_only(identity)
        slip = _store_payslip(identity, _pdf_text(payload['payslip_base64']))
        entry_id, origin = f"payslip-{slip['id']}", 'payslip'
    elif payload.get('source') == 'file':
        origin = 'file'
    try:
        if entry_id:
            # Uploading the same payslip again replaces its income instead of adding it twice.
            for row in _income_rows(source, identity['user_id'], income_entries.PREFIX):
                if row['sk'].endswith(f'#{entry_id}'):
                    source.delete_item(Key={'pk': row['pk'], 'sk': row['sk']})
        source.put_item(Item={'pk': f"USER#{identity['user_id']}", 'sk': income_entries.entry_key(entry, entry_id),
                              **entry, 'source': origin, 'updated_at': now()})
    except Exception as exc:
        print(f'income_save_failed: {type(exc).__name__}')
        raise ApiError(503, 'No pudimos guardar el ingreso') from None
    put_audit(identity['user_id'], 'finance.income.added', entry['date'][:7])
    return income_list(identity)


def income_delete(identity: dict[str, str], month: str, entry_id: str) -> dict[str, Any]:
    source = _income_table(identity)
    if not income_entries.valid_ids(month, entry_id):
        raise ApiError(400, 'Ingreso inválido')
    # 'total' is the older hand-typed monthly total; everything else is an individual entry.
    sort_key = f'FINANCE_INCOME#{month}' if entry_id == 'total' else f'{income_entries.PREFIX}{month}#{entry_id}'
    try:
        source.delete_item(Key={'pk': f"USER#{identity['user_id']}", 'sk': sort_key})
    except Exception as exc:
        print(f'income_delete_failed: {type(exc).__name__}')
        raise ApiError(503, 'No pudimos borrar el ingreso') from None
    put_audit(identity['user_id'], 'finance.income.deleted', month)
    return income_list(identity)


def payslips_list(identity: dict[str, str]) -> dict[str, Any]:
    _owner_only(identity)
    try:
        items = _payslip_items(identity)
    except Exception as exc:
        print(f"payslips_read_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos leer los recibos ahora") from exc
    for item in items:
        item.pop("sk", None)
        item.pop("pk", None)
    summary = payslip.summarize(items)
    return {"payslips": sorted(items, key=lambda s: s["period"], reverse=True), "summary": summary, "currency": "ARS",
            "fx": _payslip_rates({item["period"] for item in items})}


def _payslip_rates(periods: set[str]) -> dict[str, Any] | None:
    """Dollar quotes of each payslip month. Without them the page stays in pesos."""
    if not periods:
        return None
    try:
        return fx_rates.monthly_rates(fx_rates.house_series(), periods, today=date.today())
    except fx_rates.FxError as exc:
        print(f"payslips_fx_failed: {exc}")
        return None


def payslips_delete(identity: dict[str, str], period: str) -> dict[str, Any]:
    _owner_only(identity)
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])(-extra-[a-z0-9]{1,8})?", period or ""):
        raise ApiError(400, "Período inválido")
    table.delete_item(Key={"pk": f"USER#{identity['user_id']}", "sk": f"PAYSLIP#{period}"})
    # The income registered from this payslip goes with it.
    for row in _income_rows(table, identity['user_id'], income_entries.PREFIX):
        if row['sk'].endswith(f'#payslip-{period}'):
            table.delete_item(Key={'pk': row['pk'], 'sk': row['sk']})
    put_audit(identity["user_id"], "finance.payslip.deleted", period)
    return payslips_list(identity)


BALANZ_MAX_BYTES = 5 * 1024 * 1024


def _investment_items(identity: dict[str, str]) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    kwargs: dict[str, Any] = {
        "KeyConditionExpression": Key("pk").eq(f"USER#{identity['user_id']}") & Key("sk").begins_with("INVEST#"),
        "ConsistentRead": True,
    }
    while True:
        result = table.query(**kwargs)
        items.extend(_from_dynamo(item) for item in result.get("Items", []))
        if "LastEvaluatedKey" not in result:
            return items
        kwargs["ExclusiveStartKey"] = result["LastEvaluatedKey"]


def investments_import(identity: dict[str, str], payload: Any) -> dict[str, Any]:
    _owner_only(identity)
    raw = _decode_upload(payload.get("file_base64") if isinstance(payload, dict) else None, BALANZ_MAX_BYTES, "el archivo")
    try:
        parsed = balanz.read_upload(raw)
    except balanz.BalanzError as exc:
        raise ApiError(400, str(exc)) from exc
    except Exception as exc:
        print(f"balanz_read_failed: {type(exc).__name__}")
        raise ApiError(400, "No pude leer el archivo de Balanz") from exc
    # Only parsed figures are stored. Identifiers (comitente, CUIT, names) are never copied from the file.
    user_pk = f"USER#{identity['user_id']}"
    kind, data = parsed["kind"], parsed["data"]
    if kind == "holdings":
        table.put_item(Item=_to_dynamo({"pk": user_pk, "sk": f"INVEST#HOLDINGS#{data['as_of']}", "item_type": "holdings",
                                        **data, "uploaded_at": now()}))
    else:
        prefix = "MOV" if kind == "movements" else "TRADE"
        with table.batch_writer() as batch:
            for row in data if kind == "movements" else data["trades"]:
                batch.put_item(Item=_to_dynamo({"pk": user_pk, "sk": f"INVEST#{prefix}#{row['id']}", "item_type": kind,
                                                **row, "uploaded_at": now()}))
    put_audit(identity["user_id"], "finance.investments.imported", kind)
    return investments_summary(identity)


def investments_summary(identity: dict[str, str]) -> dict[str, Any]:
    _owner_only(identity)
    try:
        items = _investment_items(identity)
    except Exception as exc:
        print(f"investments_read_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos leer las inversiones ahora") from exc
    for item in items:
        item.pop("pk", None)
        item.pop("sk", None)
        item.pop("uploaded_at", None)
    snapshots = sorted((i for i in items if i.get("item_type") == "holdings"), key=lambda i: i["as_of"], reverse=True)
    movements = sorted((i for i in items if i.get("item_type") == "movements"), key=lambda i: i["date"], reverse=True)
    trades = sorted((i for i in items if i.get("item_type") == "trades"), key=lambda i: i["trade_date"], reverse=True)
    for item in snapshots + movements + trades:
        item.pop("item_type", None)
    return {
        "holdings": snapshots[0] if snapshots else None,
        "holdings_history": [{"as_of": s["as_of"], "holdings_total": s["holdings_total"]} for s in snapshots],
        "income_by_month": balanz.income_by_month(movements),
        "movements": movements,
        "trades": trades,
        "currency": "ARS",
    }


CAPTURE_IMAGE_MAX_BYTES = 4 * 1024 * 1024
CAPTURE_AUDIO_MAX_BYTES = 2 * 1024 * 1024
CAPTURE_AUDIO_MAX_SECONDS = 60


def _decode_upload(value: Any, max_bytes: int, label: str) -> bytes:
    if not isinstance(value, str) or not value:
        raise ApiError(400, f"Falta {label}")
    try:
        raw = base64.b64decode(value, validate=True)
    except (ValueError, TypeError):
        raise ApiError(400, f"No pude leer {label}")
    if len(raw) > max_bytes:
        raise ApiError(413, f"{label[0].upper() + label[1:]} supera el tamaño permitido")
    return raw


def _is_image(raw: bytes) -> bool:
    return raw.startswith(b"\xff\xd8\xff") or raw.startswith(b"\x89PNG\r\n\x1a\n") or (raw[:4] == b"RIFF" and raw[8:12] == b"WEBP")


def _is_audio(raw: bytes) -> tuple[bool, str]:
    if raw.startswith(b"\x1a\x45\xdf\xa3"):
        return True, "webm"
    if raw.startswith(b"OggS"):
        return True, "ogg"
    return False, ""


def _invoke_agent(action: str, identity: dict[str, str], body: dict[str, Any]) -> dict[str, Any]:
    function = os.environ.get("FINANCE_AGENT_FUNCTION_NAME", "")
    if not function:
        raise ApiError(503, "La carga desde la web todavía no está conectada")
    try:
        result = boto3.client("lambda", config=Config(connect_timeout=3, read_timeout=24, retries={"max_attempts": 0})).invoke(
            FunctionName=function, InvocationType="RequestResponse",
            Payload=json.dumps({"action": action, "user_id": identity["user_id"], **body}).encode())
        if result.get("FunctionError"):
            raise ValueError("agent failure")
        raw = result["Payload"].read(65537)
        if len(raw) > 65536:
            raise ValueError("oversized")
        answer = json.loads(raw)
    except Exception as exc:
        print(f"finance_capture_failed type={type(exc).__name__}")
        raise ApiError(503, "No pudimos procesar la carga ahora. Probá de nuevo en unos minutos.") from None
    if answer.get("statusCode") != 200:
        raise ApiError(int(answer.get("statusCode") or 400), str(answer.get("error") or "No pudimos procesar la carga."))
    return answer


def finance_capture_receipt(identity: dict[str, str], payload: Any) -> dict[str, Any]:
    _owner_only(identity)
    if not isinstance(payload, dict):
        raise ApiError(400, "Enviá la foto del ticket")
    raw = _decode_upload(payload.get("image_base64"), CAPTURE_IMAGE_MAX_BYTES, "la foto")
    if not _is_image(raw):
        raise ApiError(400, "El archivo no es una imagen (JPG, PNG o WEBP)")
    filename = str(payload.get("filename") or "ticket.jpg")[:120]
    answer = _invoke_agent("finance_web_receipt", identity, {"image_base64": payload["image_base64"], "filename": filename})
    put_audit(identity["user_id"], "finance.capture.receipt", "web")
    return {"message": answer.get("message", "")}


def finance_capture_voice(identity: dict[str, str], payload: Any) -> dict[str, Any]:
    _owner_only(identity)
    if not isinstance(payload, dict):
        raise ApiError(400, "Enviá el audio")
    raw = _decode_upload(payload.get("audio_base64"), CAPTURE_AUDIO_MAX_BYTES, "el audio")
    ok, mime = _is_audio(raw)
    if not ok:
        raise ApiError(400, "El audio no tiene un formato compatible (WebM u OGG)")
    try:
        seconds = int(payload.get("duration_seconds") or 0)
    except (TypeError, ValueError):
        raise ApiError(400, "La duración del audio no es válida")
    if not 0 < seconds <= CAPTURE_AUDIO_MAX_SECONDS:
        raise ApiError(400, "El audio debe durar hasta 60 segundos")
    answer = _invoke_agent("finance_web_voice", identity, {"audio_base64": payload["audio_base64"], "mime": mime,
                                                           "duration_seconds": seconds})
    put_audit(identity["user_id"], "finance.capture.voice", "web")
    return {"transcript": answer.get("transcript", ""), "expense": answer.get("expense", {})}


def finance_capture_voice_save(identity: dict[str, str], payload: Any) -> dict[str, Any]:
    _owner_only(identity)
    if not isinstance(payload, dict):
        raise ApiError(400, "Revisá el gasto antes de guardarlo")
    fields = {key: payload.get(key) for key in ("amount", "merchant", "expense_date", "category", "subcategory")}
    answer = _invoke_agent("finance_web_voice_save", identity, {**fields, "source": "web_voice"})
    put_audit(identity["user_id"], "finance.capture.saved", "web")
    return {"saved": bool(answer.get("saved")), "expense_id": answer.get("expense_id")}


def finance_income_analysis(identity: dict[str, str], params: dict[str, Any]) -> dict[str, Any]:
    """Salary history from payslips, compared with monthly inflation."""
    _owner_only(identity)
    raw_year = str((params or {}).get("year") or "").strip()
    year = None
    if raw_year:
        if not raw_year.isdigit() or not 2000 <= int(raw_year) <= 2100:
            raise ApiError(400, "El año no es válido")
        year = int(raw_year)
    try:
        items = _payslip_items(identity)
    except Exception as exc:
        print(f"income_payslips_read_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos leer tus recibos ahora") from exc
    try:
        series = inflation_rates.monthly_series()
    except inflation_rates.InflationError as exc:
        print(f"inflation_unavailable: {exc}")
        raise ApiError(503, "No pudimos obtener la inflación mensual ahora") from exc
    result = salary_analysis.analyze(items, series, year=year)
    result["inflation_source"] = {"name": "Argentina Datos", "series": "IPC mensual"}
    put_audit(identity["user_id"], "finance.income.read", str(year or "all"))
    return result


def _bank_incomes(identity: dict[str, str], start: str, end: str) -> dict[str, dict[str, Any]]:
    """Money received in Mercado Pago and in the bank, by month. Nothing if it cannot be read."""
    try:
        client, bigquery = _owner_bigquery(identity)
        first = date.fromisoformat(f"{start}-01")
        last = date.fromisoformat(f"{end}-01")
        last = date(last.year + last.month // 12, last.month % 12 + 1, 1) - timedelta(days=1)
        sql = bank_income_query(FORECAST_GCP_PROJECT_ID, FORECAST_BQ_DATASET, FORECAST_GASTOS_VIEW)
        return bank_income_by_month(_run_bigquery(client, bigquery, sql, [("start", "DATE", first), ("end", "DATE", last)]))
    except Exception as exc:
        print(f"bank_income_failed: {type(exc).__name__}")
        return None


def finance_balance(identity: dict[str, str], params: dict[str, Any] | None = None) -> dict[str, Any]:
    if not (FORECAST_ENABLED and FORECAST_OWNER_SUB and hmac.compare_digest(identity['user_id'], FORECAST_OWNER_SUB)):
        try:
            connection = user_integrations._connection(connections_table, identity['user_id'], 'gmail') if connections_table is not None else {}
        except Exception as exc:
            print(f'gmail_connection_read_failed: {type(exc).__name__}')
            raise ApiError(503, 'No pudimos cargar la conexión de Gmail') from None
        if connection.get('secret_arn'):
            try:
                rows = user_integrations.gmail_expenses(connections_table, identity['user_id'])
                result = connections_table.query(KeyConditionExpression=Key('pk').eq(f"USER#{identity['user_id']}") & Key('sk').begins_with('FINANCE_INCOME#'), ConsistentRead=True)
                incomes = [{'month': row['sk'].split('#', 1)[1], 'amount': row['amount']} for row in result.get('Items', []) if row['sk'].startswith('FINANCE_INCOME#')]
                incomes = income_entries.month_totals(incomes, _income_rows(connections_table, identity['user_id'], income_entries.PREFIX))
                return build_gmail_balance(rows, incomes, today=datetime.now(ZoneInfo('America/Argentina/Buenos_Aires')).date(), incomplete=bool(connection.get('next_page_token')) or not connection.get('last_sync_at'))
            except Exception as exc:
                print(f'gmail_balance_failed: {type(exc).__name__}')
                raise ApiError(503, 'No pudimos cargar el balance de Gmail') from None
    forecast = finance_forecast(identity)  # Existing owner guard also protects the warehouse read.
    start = forecast['period']['history_start'][:7]
    end = forecast['period']['forecast_month'][:7]
    try:
        result = table.query(KeyConditionExpression=Key('pk').eq(f"USER#{identity['user_id']}") &
                             Key('sk').between(f'FINANCE_INCOME#{start}', f'FINANCE_INCOME#{end}'),
                             ConsistentRead=True)
        incomes = [{'month': row['sk'].split('#', 1)[1], 'amount': row['amount']}
                   for row in result.get('Items', []) if row['sk'].startswith('FINANCE_INCOME#')]
        typed = [row for row in result.get('Items', []) if row['sk'].startswith('FINANCE_INCOME#')]
        entries = [row for row in _with_payslips(identity, table, _income_rows(table, identity['user_id'], income_entries.PREFIX), typed)
                   if start <= income_entries.parse_key(row['sk'])[0] <= end]
        wanted = str((params or {}).get('bank_income') or '1') != '0'
        bank = _bank_incomes(identity, start, end) if wanted else None
        report = build_balance(forecast, income_entries.month_totals(incomes, entries), bank if wanted and bank is not None else None)
        report['bank_income'] = {'included': bool(wanted and bank is not None), 'available': bank is not None or not wanted}
        return report
    except Exception as exc:
        print(f'finance_balance_failed: {type(exc).__name__}')
        raise ApiError(503, 'No pudimos cargar el balance mensual') from None


def finance_save_income(identity: dict[str, str], month: str, payload: dict) -> dict:
    try:
        enabled, owner_sub = finance_owner_config()
        is_owner = bool(enabled and owner_sub and hmac.compare_digest(identity['user_id'], owner_sub))
        gmail_connected = False if is_owner or connections_table is None else bool(user_integrations._connection(connections_table, identity['user_id'], 'gmail').get('secret_arn'))
        income_table = table if is_owner or not gmail_connected else connections_table
        return save_income(income_table, user_id=identity['user_id'], enabled=is_owner or gmail_connected,
                           owner_sub=identity['user_id'] if is_owner or gmail_connected else '', month=month, payload=payload,
                           today=datetime.now(ZoneInfo('America/Argentina/Buenos_Aires')).date(), updated_at=now())
    except PermissionError:
        raise ApiError(403, 'Tu cuenta todavía no tiene una fuente financiera vinculada') from None
    except ValueError as exc:
        raise ApiError(400, str(exc)) from None
    except Exception as exc:
        print(f'finance_income_save_failed: {type(exc).__name__}')
        raise ApiError(503, 'No pudimos guardar el ingreso mensual') from None


def profile_overview(identity):
    enabled, owner_sub = finance_owner_config()
    overview = workspace_overview(identity, ensure_profile(identity), enabled=enabled,
        owner_sub=owner_sub, finance_bot=os.environ.get('FINANCE_BOT_USERNAME', ''),
        groups_bot=os.environ.get('GROUPS_BOT_USERNAME', ''))
    try:
        connections = user_integrations.status(connections_table, identity['user_id']) if connections_table is not None else {}
    except Exception as exc:
        print(f'integrations_status_failed: {type(exc).__name__}')
        connections = {}
    for source in overview['sources']:
        if source['id'] in connections:
            source['status'] = 'linked' if connections[source['id']]['connected'] else 'setup_required'
            source['detail'] = ('Importá compras Santander compatibles desde tu Gmail.' if source['id'] == 'gmail'
                                else 'Consultá saldos y movimientos de Binance con una clave de lectura.')
    return overview


def finance_question(identity, payload):
    try:
        enabled, owner_sub = finance_owner_config()
        require_finance_owner(identity['user_id'], enabled, owner_sub)
        question = question_body(payload)
    except PermissionError:
        raise ApiError(403, 'Tu cuenta todavía no tiene una fuente financiera vinculada') from None
    except ValueError as exc:
        raise ApiError(400, str(exc)) from None
    function = os.environ.get('FINANCE_AGENT_FUNCTION_NAME', '')
    if not function:
        raise ApiError(503, 'El asistente web todavía no está conectado')
    hour = datetime.now(timezone.utc).strftime('%Y-%m-%d-%H')
    try:
        table.update_item(Key={'pk': f"USER#{identity['user_id']}", 'sk': f'FINANCE_CHAT_QUOTA#{hour}'},
            UpdateExpression='SET #ttl = :ttl ADD calls :one',
            ConditionExpression='attribute_not_exists(calls) OR calls < :limit',
            ExpressionAttributeNames={'#ttl': 'ttl'},
            ExpressionAttributeValues={':ttl': int(time.time()) + 86400, ':one': 1, ':limit': 30})
    except ClientError as exc:
        if exc.response.get('Error', {}).get('Code') == 'ConditionalCheckFailedException':
            raise ApiError(429, 'Alcanzaste las 30 consultas de esta hora. Probá más tarde.') from None
        raise ApiError(503, 'El asistente no está disponible ahora') from None
    except Exception:
        raise ApiError(503, 'El asistente no está disponible ahora') from None
    try:
        result = boto3.client('lambda', config=Config(connect_timeout=3, read_timeout=24, retries={'max_attempts': 0})).invoke(
            FunctionName=function, InvocationType='RequestResponse',
            Payload=json.dumps({'action': 'finance_web_question', 'user_id': identity['user_id'], 'question': question}).encode())
        if result.get('FunctionError'):
            raise ValueError('agent failure')
        raw = result['Payload'].read(65537)
        if len(raw) > 65536:
            raise ValueError('oversized')
        answer = json.loads(raw)
        if answer.get('statusCode') != 200 or not isinstance(answer.get('answer'), str) or not 1 <= len(answer['answer']) <= 4000:
            raise ValueError('invalid response')
        return {'answer': answer['answer'], 'source': 'finance_agent', 'read_only': True}
    except Exception as exc:
        print(f'finance_assistant_failed type={type(exc).__name__}')
        raise ApiError(503, 'No pude consultar tus gastos ahora. Probá nuevamente en unos minutos.') from None
def _merchant_mapping_client(identity: dict[str, str]):
    if not MERCHANT_MAPPING_ENABLED:
        raise ApiError(503, "La revisión de comercios todavía no está habilitada")
    if not MERCHANT_MAPPING_OWNER_SUB:
        raise ApiError(503, "La fuente personal de BigQuery todavía no está vinculada")
    if not hmac.compare_digest(identity["user_id"], MERCHANT_MAPPING_OWNER_SUB):
        raise ApiError(403, "Esta sección está disponible para la cuenta dueña de los datos")
    return _forecast_bigquery_client()


def _merchant_fqn(table_name: str) -> str:
    if not table_name.replace("_", "").isalnum():
        raise ApiError(503, "La configuración de las tablas de mapeo es inválida")
    if not FORECAST_GCP_PROJECT_ID or not FORECAST_BQ_DATASET:
        raise ApiError(503, "BigQuery todavía no está conectado")
    return f"`{FORECAST_GCP_PROJECT_ID}.{FORECAST_BQ_DATASET}.{table_name}`"


def merchant_mapping_options(identity: dict[str, str]) -> dict[str, Any]:
    client, bigquery = _merchant_mapping_client(identity)
    query = f"""
    SELECT DISTINCT flow, match_type, match_value, comercio_raw, comercio_depurado,
           categoria, IFNULL(subcategoria, '') AS subcategoria
    FROM {_merchant_fqn(FORECAST_MAPPING_TABLE)}
    WHERE IFNULL(activo, TRUE) = TRUE
      AND IFNULL(review_status, 'confirmed') IN ('confirmed', 'corrected', 'manual', 'auto_applied')
      AND NULLIF(TRIM(comercio_depurado), '') IS NOT NULL
      AND NULLIF(TRIM(categoria), '') IS NOT NULL
    ORDER BY comercio_depurado, categoria, subcategoria
    LIMIT @limit
    """
    rows = [dict(row.items()) for row in client.query(
        query,
        job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("limit", "INT64", 2500),
        ]),
    ).result()]
    custom = _saved_names(identity["user_id"])
    categories = sorted({str(row.get("categoria") or "").strip() for row in rows if row.get("categoria")} | set(custom["category"]))
    subcategories: dict[str, set[str]] = {}
    for row in rows:
        category = str(row.get("categoria") or "").strip()
        subcategory = str(row.get("subcategoria") or "").strip()
        if category and subcategory:
            subcategories.setdefault(category, set()).add(subcategory)
    return {
        "mappings": rows,
        "merchants": sorted({str(row.get("comercio_depurado") or "").strip() for row in rows if row.get("comercio_depurado")} | set(custom["merchant"])),
        "categories": categories,
        "custom": {"merchants": custom["merchant"], "categories": custom["category"]},
        "subcategories": {key: sorted(values) for key, values in subcategories.items()},
        "flows": [{"value": value, "label": FLOW_LABELS[value]} for value in sorted(SUPPORTED_FLOWS)],
        "places_enabled": bool(MERCHANT_PLACES_ENABLED and GOOGLE_PLACES_API_KEY),
    }


def _saved_names(user_id: str) -> dict[str, list[str]]:
    """Names created by hand. The rules keep working if they cannot be read."""
    names: dict[str, list[str]] = {kind: [] for kind in corrections.CATALOG_KINDS}
    try:
        items = table.query(KeyConditionExpression=Key("pk").eq(f"USER#{user_id}") & Key("sk").begins_with("CATALOG#")).get("Items", [])
    except Exception as exc:
        print(f"catalog_read_failed: {type(exc).__name__}")
        return names
    for item in items:
        if item.get("kind") in names:
            names[item["kind"]].append(str(item.get("name") or ""))
    return {kind: sorted(values, key=str.casefold) for kind, values in names.items()}


def _saved_name_add(user_id: str, kind: str, name: str) -> None:
    table.put_item(Item={"pk": f"USER#{user_id}", "sk": corrections.catalog_key(kind, name), "kind": kind, "name": name, "created_at": now()})


def catalog_save(identity: dict[str, str], payload: Any, *, remove: bool = False) -> dict[str, Any]:
    _merchant_mapping_client(identity)  # Same owner-only access as the merchant rules.
    try:
        kind, name = corrections.parse_catalog_entry(payload)
    except ValueError as exc:
        raise ApiError(400, str(exc)) from None
    try:
        if remove:
            table.delete_item(Key={"pk": f"USER#{identity['user_id']}", "sk": corrections.catalog_key(kind, name)})
        else:
            _saved_name_add(identity["user_id"], kind, name)
    except Exception as exc:
        print(f"catalog_write_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos guardar ahora") from None
    put_audit(identity["user_id"], "finance.catalog.removed" if remove else "finance.catalog.added", kind)
    custom = _saved_names(identity["user_id"])
    return {"custom": {"merchants": custom["merchant"], "categories": custom["category"]}}


def merchant_mapping_candidates(identity: dict[str, str], limit: int = 40) -> list[dict[str, Any]]:
    client, bigquery = _merchant_mapping_client(identity)
    try:
        limit = max(1, min(int(limit), 100))
    except (TypeError, ValueError) as exc:
        raise ApiError(400, "El límite debe ser un número") from exc
    query = f"""
    SELECT candidate_id, flow, comercio_raw, comercio_normalizado, first_seen,
           last_seen, appearance_count, status, suggested_match_type,
           suggested_match_value, suggested_comercio_depurado, suggested_categoria,
           suggested_subcategoria, confidence, suggestion_source, rationale, place_id
    FROM {_merchant_fqn(MERCHANT_MAPPING_REVIEW_TABLE)}
    WHERE status IN ('pending', 'suggested', 'needs_manual', 'auto_applied')
    ORDER BY appearance_count DESC, last_seen DESC
    LIMIT @limit
    """
    try:
        rows = client.query(query, job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("limit", "INT64", limit),
        ])).result()
        return [{
            key: value.isoformat() if hasattr(value, "isoformat") else value
            for key, value in dict(row.items()).items()
        } for row in rows]
    except Exception as exc:
        print(f"merchant_mapping_candidates_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos cargar los comercios pendientes") from exc


def _google_place_suggestions(query: str, categories: list[str]) -> list[dict[str, Any]]:
    if not (MERCHANT_PLACES_ENABLED and GOOGLE_PLACES_API_KEY):
        return []
    try:
        result = requests.post(
            "https://places.googleapis.com/v1/places:searchText",
            headers={
                "Content-Type": "application/json",
                "X-Goog-Api-Key": GOOGLE_PLACES_API_KEY,
                "X-Goog-FieldMask": "places.id,places.displayName,places.primaryType,places.formattedAddress",
            },
            json={"textQuery": query, "languageCode": "es", "regionCode": "AR", "maxResultCount": 3},
            timeout=5,
        )
        result.raise_for_status()
        places = result.json().get("places") or []
        return [{
            "place_id": place.get("id"),
            "merchant": (place.get("displayName") or {}).get("text", ""),
            "primary_type": place.get("primaryType", ""),
            "address": place.get("formattedAddress", ""),
            "category": category_hint_for_place(place.get("primaryType", ""), categories),
            "source": "google_places",
        } for place in places if (place.get("displayName") or {}).get("text")]
    except Exception as exc:
        print(f"merchant_places_lookup_failed: {type(exc).__name__}")
        return []


def suggest_merchant_mapping(identity: dict[str, str], payload: dict[str, Any]) -> dict[str, Any]:
    flow = str(payload.get("flow") or "").strip()
    raw = str(payload.get("raw_merchant") or "").strip()
    if flow not in SUPPORTED_FLOWS or not raw or len(raw) > 200:
        raise ApiError(400, "Indicá un comercio y un origen válidos")
    client, bigquery = _merchant_mapping_client(identity)
    options = merchant_mapping_options(identity)
    existing = suggest_existing_mapping(raw, flow, options["mappings"])
    places = _google_place_suggestions(raw, options["categories"]) if payload.get("include_places") else []
    return {"existing_match": existing, "places": places, "places_enabled": options["places_enabled"]}


def save_merchant_mapping(identity: dict[str, str], payload: dict[str, Any]) -> dict[str, Any]:
    try:
        mapping = validate_mapping_payload(payload)
    except ValueError as exc:
        raise ApiError(400, str(exc)) from exc
    client, bigquery = _merchant_mapping_client(identity)
    mapping_table = _merchant_fqn(FORECAST_MAPPING_TABLE)
    match_norm = (
        str(mapping["match_value"] or "")
        if mapping["match_type"] == "regex"
        else normalize_merchant(mapping["match_value"] or "")
    )
    provenance = str(payload.get("source") or "manual")
    if provenance not in {"manual", "existing_mapping", "google_places"}:
        provenance = "manual"
    mapping_source = f"web:{provenance}"
    merge = f"""
    MERGE {mapping_table} AS target
    USING (SELECT
      @flow AS flow, @match_type AS match_type, @match_value AS match_value,
      @merchant AS comercio_depurado, @category AS categoria,
      @subcategory AS subcategoria, @raw AS comercio_raw,
      @mapping_source AS mapping_source, @candidate_id AS candidate_id
    ) AS source
    ON target.flow = source.flow
      AND target.match_type = source.match_type
      AND target.match_value = source.match_value
    WHEN MATCHED THEN UPDATE SET
      comercio_depurado = source.comercio_depurado,
      categoria = source.categoria,
      subcategoria = source.subcategoria,
      comercio_raw = source.comercio_raw,
      mapping_source = source.mapping_source,
      confidence = 100,
      review_status = 'confirmed',
      candidate_id = source.candidate_id,
      prioridad = 100,
      activo = TRUE,
      ins_dttm = CURRENT_TIMESTAMP(),
      updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (
      flow, match_type, match_value, comercio_depurado, categoria, subcategoria,
      comercio_raw, prioridad, activo, ins_dttm, mapping_source, confidence,
      review_status, candidate_id, updated_at
    ) VALUES (
      source.flow, source.match_type, source.match_value, source.comercio_depurado,
      source.categoria, source.subcategoria, source.comercio_raw, 100, TRUE,
      CURRENT_TIMESTAMP(), source.mapping_source, 100, 'confirmed',
      source.candidate_id, CURRENT_TIMESTAMP()
    )
    """
    config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("flow", "STRING", mapping["flow"]),
        bigquery.ScalarQueryParameter("match_type", "STRING", mapping["match_type"]),
        bigquery.ScalarQueryParameter("match_value", "STRING", match_norm),
        bigquery.ScalarQueryParameter("merchant", "STRING", mapping["merchant"]),
        bigquery.ScalarQueryParameter("category", "STRING", mapping["category"]),
        bigquery.ScalarQueryParameter("subcategory", "STRING", mapping["subcategory"]),
        bigquery.ScalarQueryParameter("raw", "STRING", mapping["raw_merchant"]),
        bigquery.ScalarQueryParameter("mapping_source", "STRING", mapping_source),
        bigquery.ScalarQueryParameter("candidate_id", "STRING", mapping["candidate_id"]),
    ])
    try:
        client.query(merge, job_config=config).result()
    except Exception as exc:
        print(f"merchant_mapping_save_failed: {type(exc).__name__}")
        raise ApiError(503, "No pudimos guardar el mapeo en BigQuery") from exc

    candidate_id = mapping["candidate_id"]
    if candidate_id:
        try:
            client.query(
                f"""UPDATE {_merchant_fqn(MERCHANT_MAPPING_REVIEW_TABLE)}
                    SET status = 'confirmed', reviewed_at = CURRENT_TIMESTAMP(),
                        reviewed_by = @reviewed_by, updated_at = CURRENT_TIMESTAMP()
                    WHERE candidate_id = @candidate_id""",
                job_config=bigquery.QueryJobConfig(query_parameters=[
                    bigquery.ScalarQueryParameter("reviewed_by", "STRING", f"web:{identity['user_id']}"),
                    bigquery.ScalarQueryParameter("candidate_id", "STRING", candidate_id),
                ]),
            ).result()
        except Exception as exc:
            print(f"merchant_mapping_candidate_update_failed: {type(exc).__name__}")
    if mapping["match_type"] != "regex":
        try:
            client.query(
                f"""UPDATE {_merchant_fqn(MERCHANT_MAPPING_UNMAPPED_TABLE)}
                    SET resolved = TRUE
                    WHERE flow = @flow AND IFNULL(resolved, FALSE) = FALSE
                      AND REGEXP_REPLACE(UPPER(IFNULL(comercio_normalizado, '')), r'[^A-Z0-9]+', '')
                          LIKE CONCAT('%', @match_value, '%')""",
                job_config=bigquery.QueryJobConfig(query_parameters=[
                    bigquery.ScalarQueryParameter("flow", "STRING", mapping["flow"]),
                    bigquery.ScalarQueryParameter("match_value", "STRING", match_norm),
                ]),
            ).result()
        except Exception as exc:
            # The mapping is already committed; a streaming-buffer delay must not
            # make the UI report the confirmed rule as failed.
            print(f"merchant_mapping_queue_resolve_skipped: {type(exc).__name__}")
    put_audit(identity["user_id"], "merchant_mapping.saved", f"{mapping['flow']}:{match_norm}")
    return {"saved": True, "flow": mapping["flow"], "merchant": mapping["merchant"], "category": mapping["category"], "subcategory": mapping["subcategory"] or ""}


def list_groups(user_id: str) -> list[dict[str, Any]]:
    memberships = table.query(KeyConditionExpression=Key("pk").eq(f"USER#{user_id}") & Key("sk").begins_with("GROUP#")).get("Items", [])
    groups = []
    for membership in memberships:
        group = get_item(f"GROUP#{membership['group_id']}", "META", required=False)
        if group:
            groups.append({**group, "role": membership["role"]})
    return groups


def create_group(user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    name = str(payload.get("name", "")).strip()
    if not 2 <= len(name) <= 80:
        raise ApiError(400, "El nombre del grupo debe tener entre 2 y 80 caracteres")
    kind = payload.get('kind', 'general')
    if kind not in ('general', 'household'):
        raise ApiError(400, 'Tipo de grupo inválido')
    group_id = uuid.uuid4().hex
    created = now()
    group = {"pk": f"GROUP#{group_id}", "sk": "META", "group_id": group_id, "name": name, "kind": kind, "currency": "ARS", "owner_user_id": user_id, "created_at": created}
    membership = {"pk": f"GROUP#{group_id}", "sk": f"MEMBER#{user_id}", "group_id": group_id, "user_id": user_id, "role": "owner", "active": True, "created_at": created}
    reverse = {"pk": f"USER#{user_id}", "sk": f"GROUP#{group_id}", "group_id": group_id, "role": "owner", "created_at": created}
    dynamodb.meta.client.transact_write_items(TransactItems=[{"Put": {"TableName": TABLE_NAME, "Item": marshal(group)}}, {"Put": {"TableName": TABLE_NAME, "Item": marshal(membership)}}, {"Put": {"TableName": TABLE_NAME, "Item": marshal(reverse)}}])
    put_audit(user_id, "group.created", group_id)
    return group


def update_group_kind(group_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    member = assert_member(group_id, user_id)
    if member.get('role') != 'owner':
        raise ApiError(403, 'Solo quien administra el grupo puede cambiar su tipo')
    if set(payload) != {'kind'} or payload['kind'] not in ('general', 'household'):
        raise ApiError(400, 'Tipo de grupo inválido')
    result = table.update_item(Key={'pk': f'GROUP#{group_id}', 'sk': 'META'},
                               UpdateExpression='SET #kind = :kind',
                               ConditionExpression='attribute_exists(pk)',
                               ExpressionAttributeNames={'#kind': 'kind'},
                               ExpressionAttributeValues={':kind': payload['kind']},
                               ReturnValues='ALL_NEW')
    put_audit(user_id, 'group.kind.updated', group_id)
    return result['Attributes']


def create_invite(group_id: str, user_id: str) -> dict[str, Any]:
    assert_member(group_id, user_id)
    token = secrets.token_urlsafe(24)
    invite = {"pk": f"INVITE#{token}", "sk": "META", "token": token, "group_id": group_id, "created_by": user_id, "created_at": now(), "ttl": int(time.time()) + 7 * 86400}
    table.put_item(Item=invite)
    put_audit(user_id, "invite.created", group_id)
    return {"token": token, "expires_in_days": 7}


def accept_invite(token: str, user_id: str) -> dict[str, Any]:
    invite = get_item(f"INVITE#{token}", "META")
    group_id = invite["group_id"]
    created = now()
    member = {"pk": f"GROUP#{group_id}", "sk": f"MEMBER#{user_id}", "group_id": group_id, "user_id": user_id, "role": "member", "active": True, "created_at": created}
    reverse = {"pk": f"USER#{user_id}", "sk": f"GROUP#{group_id}", "group_id": group_id, "role": "member", "created_at": created}
    try:
        dynamodb.meta.client.transact_write_items(TransactItems=[{"Put": {"TableName": TABLE_NAME, "Item": marshal(member)}}, {"Put": {"TableName": TABLE_NAME, "Item": marshal(reverse)}}, {"Delete": {"TableName": TABLE_NAME, "Key": marshal({"pk": f"INVITE#{token}", "sk": "META"}), "ConditionExpression": "attribute_exists(pk)"}}])
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "TransactionCanceledException":
            raise ApiError(409, "La invitación ya fue usada o venció") from exc
        raise
    put_audit(user_id, "invite.accepted", group_id)
    return get_item(f"GROUP#{group_id}", "META")


def create_identity_link(user_id: str) -> dict[str, Any]:
    """Create a short-lived code that a pending Telegram member can claim."""
    code = secrets.token_hex(24).upper()
    item = {"pk": f"IDENTITY_LINK#{code}", "sk": "META", "code": code, "user_id": user_id, "created_at": now(), "ttl": int(time.time()) + 15 * 60}
    table.put_item(Item=item, ConditionExpression="attribute_not_exists(pk)")
    put_audit(user_id, "identity_link.created", "telegram")
    return {"code": code, "expires_in_minutes": 15, "instruction": "Enviá /vincular " + code + " al bot de grupos desde tu chat privado de Telegram."}


def claim_telegram_identity(code: str, telegram_user_id: str, display_name: str = "", channel: str = "telegram") -> dict[str, Any]:
    """Promote pending legacy Telegram memberships to the authenticated user.

    Other chat channels (WhatsApp) have no legacy memberships: they only bind the identity.
    """
    link = get_item(f"IDENTITY_LINK#{code.strip().upper()}", "META", required=False)
    if not link or int(link.get("ttl", 0)) <= int(time.time()):
        raise ApiError(400, "El código venció o ya fue utilizado")
    identity_pk = f"EXTERNAL#{channel.upper()}#{telegram_user_id}"
    existing_identity = get_item(identity_pk, "META", required=False)
    if existing_identity and existing_identity.get("user_id") != link["user_id"]:
        raise ApiError(409, f"Esta cuenta de {CHANNEL_NAMES[channel]} ya está vinculada a otra cuenta web")
    links = table.query(KeyConditionExpression=Key("pk").eq(identity_pk) & Key("sk").begins_with("GROUP#")).get("Items", [])
    if not links:
        # New users can link without legacy memberships. Bind the trusted
        # webhook identity and consume the one-time code in one transaction.
        try:
            dynamodb.meta.client.transact_write_items(TransactItems=[
                {"Put": {"TableName": TABLE_NAME, "Item": marshal({"pk": identity_pk, "sk": "META", "entity": f"{channel}_identity", "user_id": link["user_id"], "linked_at": now()}),
                         "ConditionExpression": "attribute_not_exists(user_id) OR user_id = :user",
                         "ExpressionAttributeValues": marshal({":user": link["user_id"]})}},
                {"Delete": {"TableName": TABLE_NAME, "Key": marshal({"pk": link["pk"], "sk": "META"}),
                            "ConditionExpression": "#ttl > :now AND user_id = :user",
                            "ExpressionAttributeNames": {"#ttl": "ttl"},
                            "ExpressionAttributeValues": marshal({":now": int(time.time()), ":user": link["user_id"]})}},
            ])
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "TransactionCanceledException":
                raise ApiError(409, "No pudimos usar este código. Generá uno nuevo y reintentá.") from None
            raise
        put_audit(link["user_id"], "identity_link.claimed", channel)
        return {"linked_groups": 0, "user_id": link["user_id"]}
    user_id = link["user_id"]
    for external in links:
        group_id, old_member_key = external["group_id"], external["member_key"]
        old = get_item(f"GROUP#{group_id}", f"MEMBER#{old_member_key}", required=False)
        if not old:
            continue
        existing = get_item(f"GROUP#{group_id}", f"MEMBER#{user_id}", required=False) or {}
        member = {**old, **existing, "pk": f"GROUP#{group_id}", "sk": f"MEMBER#{user_id}", "user_id": user_id, "active": True, "claim_state": "claimed", "claimed_at": now(), "display_name": display_name or existing.get("display_name") or old.get("display_name", "Usuario")}
        reverse = {"pk": f"USER#{user_id}", "sk": f"GROUP#{group_id}", "group_id": group_id, "role": existing.get("role", old.get("role", "member")), "created_at": existing.get("created_at", old.get("created_at", now())), "claimed_at": now()}
        ledger_rows = []
        query_args: dict[str, Any] = {"KeyConditionExpression": Key("pk").eq(f"GROUP#{group_id}"), "ConsistentRead": True}
        while True:
            page = table.query(**query_args)
            ledger_rows.extend(page.get("Items", []))
            if "LastEvaluatedKey" not in page:
                break
            query_args["ExclusiveStartKey"] = page["LastEvaluatedKey"]
        for row in ledger_rows:
            if row.get("entity") not in {"expense", "settlement_payment", "legacy_settlement_review"}:
                continue
            try:
                updated = replace_ledger_user_id(row, old_member_key, user_id)
            except ValueError as exc:
                raise ApiError(409, str(exc)) from exc
            if updated != row:
                table.put_item(Item=updated)
        reminder_args: dict[str, Any] = {"KeyConditionExpression": Key("pk").eq(f"USER#{old_member_key}"), "ConsistentRead": True}
        while True:
            page = table.query(**reminder_args)
            for reminder in page.get("Items", []):
                if reminder.get("entity") != "reminder":
                    continue
                table.put_item(Item={**reminder, "pk": f"USER#{user_id}", "user_id": user_id, "claimed_at": now()})
                table.delete_item(Key={"pk": reminder["pk"], "sk": reminder["sk"]})
            if "LastEvaluatedKey" not in page:
                break
            reminder_args["ExclusiveStartKey"] = page["LastEvaluatedKey"]
        dynamodb.meta.client.transact_write_items(TransactItems=[
            {"Put": {"TableName": TABLE_NAME, "Item": marshal(member)}},
            {"Put": {"TableName": TABLE_NAME, "Item": marshal(reverse)}},
            {"Delete": {"TableName": TABLE_NAME, "Key": marshal({"pk": f"GROUP#{group_id}", "sk": f"MEMBER#{old_member_key}"})}},
            {"Delete": {"TableName": TABLE_NAME, "Key": marshal({"pk": identity_pk, "sk": external["sk"]})}},
        ])
    table.put_item(Item={"pk": identity_pk, "sk": "META", "entity": "telegram_identity", "user_id": user_id, "linked_at": now()})
    table.delete_item(Key={"pk": link["pk"], "sk": "META"})
    put_audit(user_id, "identity_link.claimed", f"telegram:{telegram_user_id}")
    return {"linked_groups": len(links), "user_id": user_id}


def list_members(group_id: str) -> list[dict[str, Any]]:
    return table.query(KeyConditionExpression=Key("pk").eq(f"GROUP#{group_id}") & Key("sk").begins_with("MEMBER#")).get("Items", [])


def list_group_members(group_id: str, user_id: str) -> list[dict[str, Any]]:
    assert_member(group_id, user_id)
    return [
        {
            "user_id": str(member["user_id"]),
            "display_name": str(member.get("display_name", "Integrante")),
            "role": str(member.get("role", "member")),
            "active": bool(member.get("active", True)),
            "claim_state": str(member.get("claim_state", "claimed")),
        }
        for member in list_members(group_id)
    ]


def _active_member_ids(group_id: str) -> set[str]:
    return {str(member["user_id"]) for member in list_members(group_id) if member.get("active", True)}


def _expense_member_ids(group_id: str) -> set[str]:
    """Include legacy members who have not claimed their Divi identity yet."""
    return {
        str(member["user_id"])
        for member in list_members(group_id)
        if member.get("active", True) or member.get("claim_state") == "pending"
    }


def list_group_expenses(group_id: str, user_id: str) -> list[dict[str, Any]]:
    assert_member(group_id, user_id)
    return _group_ledger_rows(group_id, 'EXPENSE#')


def _group_ledger_rows(group_id: str, prefix: str) -> list[dict[str, Any]]:
    rows = []
    args = {'KeyConditionExpression': Key('pk').eq(f'GROUP#{group_id}') & Key('sk').begins_with(prefix), 'ConsistentRead': True}
    while True:
        page = table.query(**args)
        rows.extend(page.get('Items', []))
        if not page.get('LastEvaluatedKey'):
            return rows
        args['ExclusiveStartKey'] = page['LastEvaluatedKey']


def _expense_item(group_id: str, expense_id: str) -> dict[str, Any]:
    direct = get_item(f"GROUP#{group_id}", f"EXPENSE#{expense_id}", required=False)
    if direct:
        return direct
    # Compatibility for early Divi records whose sort key included a timestamp.
    rows = table.query(KeyConditionExpression=Key("pk").eq(f"GROUP#{group_id}") & Key("sk").begins_with("EXPENSE#")).get("Items", [])
    for row in rows:
        if row.get("expense_id") == expense_id:
            return row
    raise ApiError(404, "Gasto no encontrado")


def _expense_ledger(group_id: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    expenses = _group_ledger_rows(group_id, 'EXPENSE#')
    payments = _group_ledger_rows(group_id, 'SETTLEMENT#')
    return expenses, payments


def create_expense(group_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    assert_member(group_id, user_id)
    description = str(payload.get("description", "")).strip()
    split_method = str(payload.get("split_method", "equal"))
    participants = payload.get("participants") or []
    items = payload.get("items") if isinstance(payload.get("items"), list) else []
    if split_method == "items":
        try:
            allocations = allocations_from_items(items)
        except (ValueError, ArithmeticError) as exc:
            raise ApiError(400, str(exc)) from exc
        participants = list(allocations)
    if not description or not isinstance(participants, list):
        raise ApiError(400, "Descripción y participantes son requeridos")
    expense_date = payload.get('expense_date') or datetime.now(ZoneInfo('America/Argentina/Buenos_Aires')).date().isoformat()
    try:
        if not isinstance(expense_date, str) or date.fromisoformat(expense_date).isoformat() != expense_date:
            raise ValueError('invalid date')
    except ValueError:
        raise ApiError(400, 'La fecha del gasto es inválida') from None
    participants = [str(value) for value in participants]
    eligible_participants = _expense_member_ids(group_id)
    active_ids = _active_member_ids(group_id)
    if not set(participants).issubset(eligible_participants):
        raise ApiError(400, "Todos los participantes deben pertenecer al grupo")
    try:
        total = money(payload.get("amount"))
        if split_method == "items":
            if sum(allocations.values()) != total:
                raise ValueError("Los montos de los ítems deben sumar el total del gasto")
        else:
            allocations = expense_allocations(total, participants, split_method, payload.get("split_values"))
    except (ValueError, ArithmeticError) as exc:
        raise ApiError(400, str(exc)) from exc
    raw_payers = payload.get("payers") or [{"user_id": payload.get("paid_by") or user_id, "amount": str(total)}]
    try:
        payers = normalize_payers(total, raw_payers)
    except (ValueError, ArithmeticError) as exc:
        raise ApiError(400, str(exc)) from exc
    if not {row["user_id"] for row in payers}.issubset(active_ids):
        raise ApiError(400, "Los pagadores deben pertenecer al grupo")
    expense_id = uuid.uuid4().hex
    expense = {
        "pk": f"GROUP#{group_id}", "sk": f"EXPENSE#{expense_id}", "entity": "expense", "expense_id": expense_id,
        "group_id": group_id, "description": description, "amount": str(total), "currency": "ARS", "payers": payers,
        "allocations": {key: str(value) for key, value in allocations.items()}, "split_method": split_method,
        "items": items, "category": payload.get("category", "Otro"),
        "created_by": user_id, "created_at": now(), "expense_date": expense_date,
    }
    table.put_item(Item=expense)
    put_audit(user_id, "expense.created", expense_id)
    return expense


def update_expense(group_id: str, expense_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    assert_member(group_id, user_id)
    expense = _expense_item(group_id, expense_id)
    if expense.get("deleted_at"):
        raise ApiError(409, "El gasto fue eliminado")
    merged = {
        "description": payload.get("description", expense.get("description")),
        "amount": payload.get("amount", expense.get("amount")),
        "participants": payload.get("participants", list((expense.get("allocations") or expense.get("shares") or {}).keys())),
        "split_method": payload.get("split_method", expense.get("split_method", "equal")),
        "split_values": payload.get("split_values", expense.get("allocations") or expense.get("shares") or {}),
        "payers": payload.get("payers", expense.get("payers") or [{"user_id": expense.get("paid_by"), "amount": expense.get("amount")}]),
        "items": payload.get("items", expense.get("items", [])), "category": payload.get("category", expense.get("category", "Otro")),
        "expense_date": payload.get('expense_date', expense.get('expense_date') or str(expense.get('created_at', ''))[:10]),
    }
    replacement = create_expense(group_id, user_id, merged)
    expense["deleted_at"], expense["deleted_by"], expense["replaced_by"] = now(), user_id, replacement["expense_id"]
    table.put_item(Item=expense)
    put_audit(user_id, "expense.updated", expense_id)
    return replacement


def record_settlement_payment(group_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    assert_member(group_id, user_id)
    debtor, creditor = str(payload.get("from_user_id", "")), str(payload.get("to_user_id", ""))
    if debtor == creditor or not {debtor, creditor}.issubset(_active_member_ids(group_id)):
        raise ApiError(400, "Los participantes del pago son inválidos")
    try:
        amount = money(payload.get("amount"))
    except (ValueError, ArithmeticError) as exc:
        raise ApiError(400, str(exc)) from exc
    if amount <= 0:
        raise ApiError(400, "El pago debe ser positivo")
    payment_id = uuid.uuid4().hex
    payment = {"pk": f"GROUP#{group_id}", "sk": f"SETTLEMENT#{payment_id}", "entity": "settlement_payment", "payment_id": payment_id, "group_id": group_id, "from_user_id": debtor, "to_user_id": creditor, "amount": str(amount), "currency": "ARS", "created_by": user_id, "created_at": now()}
    table.put_item(Item=payment)
    put_audit(user_id, "settlement.recorded", payment_id)
    return payment


def group_settlements(group_id: str, user_id: str) -> dict[str, Any]:
    assert_member(group_id, user_id)
    expenses, payments = _expense_ledger(group_id)
    balances = group_balances(expenses, payments)
    for member in list_members(group_id):
        balances.setdefault(str(member["user_id"]), Decimal("0"))
    return {"balances": {key: str(value.quantize(Decimal('0.01'))) for key, value in balances.items()}, "settlements": simplify_debts(balances)}


def create_shared_gift_list(group_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    assert_member(group_id, user_id)
    name = str(payload.get("name", "")).strip()
    if not 2 <= len(name) <= 100:
        raise ApiError(400, "El nombre de la lista debe tener entre 2 y 100 caracteres")
    list_id, share_code = uuid.uuid4().hex, secrets.token_urlsafe(6).upper()[:8]
    gift_list = {"pk": f"GIFT_LIST#{list_id}", "sk": "META", "entity": "shared_gift_list", "gift_list_id": list_id, "name": name, "share_code": share_code, "created_by": user_id, "created_at": now()}
    group_link = {"pk": f"GROUP#{group_id}", "sk": f"GIFT_LIST#{list_id}", "entity": "shared_gift_list_link", "group_id": group_id, "gift_list_id": list_id, "share_code": share_code, "name": name, "created_at": now()}
    table.put_item(Item=gift_list)
    table.put_item(Item=group_link)
    table.put_item(Item={"pk": f"GIFT_LIST_CODE#{share_code}", "sk": "META", "gift_list_id": list_id, "created_at": now()}, ConditionExpression="attribute_not_exists(pk)")
    return gift_list


def link_shared_gift_list(group_id: str, user_id: str, share_code: str) -> dict[str, Any]:
    assert_member(group_id, user_id)
    code = share_code.strip().upper()
    code_item = get_item(f"GIFT_LIST_CODE#{code}", "META", required=False)
    if not code_item:
        raise ApiError(404, "No encontramos esa lista compartida")
    gift_list = get_item(f"GIFT_LIST#{code_item['gift_list_id']}", "META")
    link = {"pk": f"GROUP#{group_id}", "sk": f"GIFT_LIST#{gift_list['gift_list_id']}", "entity": "shared_gift_list_link", "group_id": group_id, "gift_list_id": gift_list["gift_list_id"], "share_code": code, "name": gift_list["name"], "linked_by": user_id, "created_at": now()}
    table.put_item(Item=link)
    return gift_list


def list_shared_gift_lists(group_id: str, user_id: str) -> list[dict[str, Any]]:
    assert_member(group_id, user_id)
    return table.query(KeyConditionExpression=Key("pk").eq(f"GROUP#{group_id}") & Key("sk").begins_with("GIFT_LIST#")).get("Items", [])


def _shared_gift_list_for_group(group_id: str, list_id: str, user_id: str) -> dict[str, Any]:
    assert_member(group_id, user_id)
    if not get_item(f"GROUP#{group_id}", f"GIFT_LIST#{list_id}", required=False):
        raise ApiError(403, "La lista no pertenece a este grupo")
    return get_item(f"GIFT_LIST#{list_id}", "META")


def add_shared_gift_item(group_id: str, list_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    _shared_gift_list_for_group(group_id, list_id, user_id)
    title = str(payload.get("title", "")).strip()
    if not 2 <= len(title) <= 140:
        raise ApiError(400, "El regalo debe tener entre 2 y 140 caracteres")
    try:
        target = money(payload.get("target_amount", 0))
    except (ValueError, ArithmeticError) as exc:
        raise ApiError(400, str(exc)) from exc
    item_id = uuid.uuid4().hex
    item = {"pk": f"GIFT_LIST#{list_id}", "sk": f"ITEM#{item_id}", "entity": "shared_gift_item", "gift_item_id": item_id, "gift_list_id": list_id, "title": title, "target_amount": str(target), "created_by": user_id, "created_at": now()}
    table.put_item(Item=item)
    return item


def record_shared_gift_contribution(group_id: str, list_id: str, item_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    _shared_gift_list_for_group(group_id, list_id, user_id)
    get_item(f"GIFT_LIST#{list_id}", f"ITEM#{item_id}")
    try:
        amount = money(payload.get("amount"))
    except (ValueError, ArithmeticError) as exc:
        raise ApiError(400, str(exc)) from exc
    if amount <= 0:
        raise ApiError(400, "El aporte debe ser positivo")
    contribution_id = uuid.uuid4().hex
    contribution = {"pk": f"GIFT_LIST#{list_id}", "sk": f"CONTRIBUTION#{item_id}#{contribution_id}", "entity": "recorded_gift_contribution", "gift_list_id": list_id, "gift_item_id": item_id, "contribution_id": contribution_id, "contributor_user_id": user_id, "amount": str(amount), "currency": "ARS", "payment_status": "RECORDED", "created_at": now()}
    table.put_item(Item=contribution)
    return contribution


def create_event(group_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    assert_member(group_id, user_id)
    celebrant_id = str(payload.get("celebrant_user_id", ""))
    assert_member(group_id, celebrant_id)
    birthday = str(payload.get("birthday_date", ""))
    try:
        date.fromisoformat(birthday)
    except ValueError as exc:
        raise ApiError(400, "La fecha de cumpleaños es inválida") from exc
    event_id = f"{celebrant_id}#{birthday[:4]}"
    event = {"pk": f"EVENT#{event_id}", "sk": "META", "event_id": event_id, "celebrant_user_id": celebrant_id, "birthday_date": birthday, "created_at": now()}
    try:
        table.put_item(Item=event, ConditionExpression="attribute_not_exists(pk)")
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        event = get_item(f"EVENT#{event_id}", "META")
    # Multiple groups can attach to the same birthday occurrence.  The wishlist
    # and its reservation lock therefore stay genuinely global to the event.
    table.put_item(Item={"pk": f"GROUP#{group_id}", "sk": f"EVENT#{event_id}", "event_id": event_id, "group_id": group_id, "celebrant_user_id": celebrant_id, "created_at": now()})
    return event


def event_for_group(event_id: str, group_id: str) -> dict[str, Any]:
    event = get_item(f"EVENT#{event_id}", "META")
    if not get_item(f"GROUP#{group_id}", f"EVENT#{event_id}", required=False):
        raise ApiError(403, "El evento no pertenece a este grupo")
    return event


def create_wishlist_item(event_id: str, group_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    event = event_for_group(event_id, group_id)
    if event["celebrant_user_id"] != user_id:
        raise ApiError(403, "Solo el cumpleañero puede editar su wishlist")
    title = str(payload.get("title", "")).strip()
    if not 2 <= len(title) <= 140:
        raise ApiError(400, "El regalo debe tener entre 2 y 140 caracteres")
    item_id = uuid.uuid4().hex
    item = {"pk": f"EVENT#{event_id}", "sk": f"WISH#{item_id}", "item_id": item_id, "event_id": event_id, "title": title, "url": str(payload.get("url", ""))[:1000], "target_amount": str(payload.get("target_amount", "0")), "created_at": now()}
    table.put_item(Item=item)
    return item


def list_wishlist(event_id: str, group_id: str, user_id: str) -> list[dict[str, Any]]:
    event_for_group(event_id, group_id)
    assert_member(group_id, user_id)
    is_celebrant = get_item(f"EVENT#{event_id}", "META")["celebrant_user_id"] == user_id
    items = table.query(KeyConditionExpression=Key("pk").eq(f"EVENT#{event_id}") & Key("sk").begins_with("WISH#")).get("Items", [])
    result = []
    for item in items:
        reservation = get_item(f"RESERVATION#{event_id}", f"ITEM#{item['item_id']}", required=False)
        visible = {key: value for key, value in item.items() if key not in {"pk", "sk"}}
        if not is_celebrant:
            visible["available"] = not bool(reservation)
        result.append(visible)
    return result


def reserve_item(event_id: str, item_id: str, group_id: str, user_id: str) -> dict[str, Any]:
    assert_member(group_id, user_id)
    event_for_group(event_id, group_id)
    get_item(f"EVENT#{event_id}", f"WISH#{item_id}")
    reservation = {"pk": f"RESERVATION#{event_id}", "sk": f"ITEM#{item_id}", "event_id": event_id, "item_id": item_id, "group_id": group_id, "reserved_by": user_id, "reserved_at": now()}
    try:
        table.put_item(Item=reservation, ConditionExpression="attribute_not_exists(pk)")
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise ApiError(409, "Este regalo ya fue reservado por otro grupo") from exc
        raise
    put_audit(user_id, "gift.reserved", f"{event_id}/{item_id}")
    return {"item_id": item_id, "available": False}


def release_item(event_id: str, item_id: str, group_id: str, user_id: str) -> None:
    assert_member(group_id, user_id)
    try:
        table.delete_item(Key={"pk": f"RESERVATION#{event_id}", "sk": f"ITEM#{item_id}"}, ConditionExpression="group_id = :group", ExpressionAttributeValues={":group": group_id})
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise ApiError(403, "Solo el grupo que reservó puede liberarlo") from exc
        raise
    put_audit(user_id, "gift.released", f"{event_id}/{item_id}")


def require_organizer_token(user_id: str) -> dict[str, Any]:
    connection = get_item(f"USER#{user_id}", "MP_OAUTH", required=False)
    if not connection or not connection.get("access_token"):
        raise ApiError(409, "El organizador debe vincular Mercado Pago antes de crear un pool")
    return connection


def create_pool(event_id: str, item_id: str, group_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    assert_member(group_id, user_id)
    reservation = get_item(f"RESERVATION#{event_id}", f"ITEM#{item_id}")
    if reservation["group_id"] != group_id:
        raise ApiError(403, "El grupo debe reservar el regalo antes de crear el pool")
    require_organizer_token(user_id)
    target = Decimal(str(payload.get("target_amount", "0")))
    if target <= 0:
        raise ApiError(400, "La meta debe ser mayor a cero")
    pool_id = uuid.uuid4().hex
    pool = {"pk": f"POOL#{pool_id}", "sk": "META", "pool_id": pool_id, "event_id": event_id, "item_id": item_id, "group_id": group_id, "organizer_user_id": user_id, "target_amount": target, "collected_amount": Decimal("0"), "status": "OPEN", "closes_at": str(payload.get("closes_at", "")), "created_at": now()}
    table.put_item(Item=pool)
    return pool


def premium_checkout(user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    card_token = str(payload.get("card_token_id", ""))
    if not MP_ACCESS_TOKEN or not MP_PREMIUM_PLAN_ID:
        raise ApiError(503, "Premium no está configurado todavía")
    if not card_token:
        raise ApiError(400, "Se requiere el token de tarjeta de Mercado Pago")
    external_reference = f"premium#{user_id}#{uuid.uuid4().hex}"
    body = {"preapproval_plan_id": MP_PREMIUM_PLAN_ID, "reason": "Divi Premium", "external_reference": external_reference, "card_token_id": card_token, "status": "authorized", "back_url": f"{FRONTEND_ORIGIN}/wallet"}
    result = mp_request("POST", "/preapproval", MP_ACCESS_TOKEN, body)
    subscription = {"pk": f"USER#{user_id}", "sk": "SUBSCRIPTION", "user_id": user_id, "external_reference": external_reference, "mp_preapproval_id": result.get("id"), "status": result.get("status", "pending"), "plan": "premium", "amount": "3000", "currency": "ARS", "updated_at": now()}
    table.put_item(Item=subscription)
    return {"status": subscription["status"], "subscription_id": subscription["mp_preapproval_id"]}


def pool_checkout(pool_id: str, user_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    pool = get_item(f"POOL#{pool_id}", "META")
    if pool["status"] != "OPEN":
        raise ApiError(409, "El pool no acepta más aportes")
    assert_member(pool["group_id"], user_id)
    amount = Decimal(str(payload.get("amount", "0")))
    if amount <= 0:
        raise ApiError(400, "El aporte debe ser mayor a cero")
    connection = require_organizer_token(pool["organizer_user_id"])
    contribution_id = uuid.uuid4().hex
    reference = f"contribution#{contribution_id}"
    contribution = {"pk": f"POOL#{pool_id}", "sk": f"CONTRIBUTION#{contribution_id}", "contribution_id": contribution_id, "pool_id": pool_id, "user_id": user_id, "amount": str(amount), "status": "PENDING", "external_reference": reference, "created_at": now()}
    preference = {"items": [{"id": contribution_id, "title": "Aporte regalo Split", "quantity": 1, "currency_id": "ARS", "unit_price": float(amount)}], "external_reference": reference, "notification_url": f"{MP_WEBHOOK_BASE_URL}/v1/webhooks/mercadopago/payments", "back_urls": {"success": f"{FRONTEND_ORIGIN}/pools/{pool_id}?payment=success", "failure": f"{FRONTEND_ORIGIN}/pools/{pool_id}?payment=failure"}, "auto_return": "approved"}
    result = mp_request("POST", "/checkout/preferences", connection["access_token"], preference)
    contribution["mp_preference_id"] = result.get("id")
    table.put_item(Item=contribution)
    return {"checkout_url": result.get("init_point"), "contribution_id": contribution_id}


def mp_request(method: str, path: str, token: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
    result = requests.request(method, f"https://api.mercadopago.com{path}", headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json", "X-Idempotency-Key": uuid.uuid4().hex}, json=body, timeout=12)
    if result.status_code >= 400:
        raise ApiError(502, "Mercado Pago rechazó la operación")
    return result.json()


def verify_mp_signature(event: dict[str, Any]) -> None:
    if not MP_WEBHOOK_SECRET:
        raise ApiError(503, "Webhook de pagos no configurado")
    headers = {key.lower(): value for key, value in event.get("headers", {}).items()}
    signature = headers.get("x-signature", "")
    request_id = headers.get("x-request-id", "")
    params = event.get("queryStringParameters") or {}
    data_id = str(params.get("data.id") or params.get("id") or "")
    values = dict(part.split("=", 1) for part in signature.split(",") if "=" in part)
    manifest = f"id:{data_id};request-id:{request_id};ts:{values.get('ts', '')};"
    expected = hmac.new(MP_WEBHOOK_SECRET.encode(), manifest.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, values.get("v1", "")):
        raise ApiError(401, "Firma de Mercado Pago inválida")


def handle_payment_webhook(event: dict[str, Any], kind: str) -> dict[str, Any]:
    verify_mp_signature(event)
    params = event.get("queryStringParameters") or {}
    payment_id = str(params.get("data.id") or params.get("id") or "")
    if not payment_id:
        return {"accepted": True}
    event_key = {"pk": "MP_EVENT", "sk": f"{kind}#{payment_id}", "received_at": now(), "ttl": int(time.time()) + 31536000}
    try:
        table.put_item(Item=event_key, ConditionExpression="attribute_not_exists(pk)")
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return {"accepted": True, "duplicate": True}
        raise
    detail = mp_request("GET", "/v1/payments/" + payment_id if kind == "payment" else "/preapproval/" + payment_id, MP_ACCESS_TOKEN)
    reference = detail.get("external_reference", "")
    if reference.startswith("contribution#"):
        contribution_id = reference.split("#", 1)[1]
        rows = table.scan(FilterExpression=Attr("contribution_id").eq(contribution_id)).get("Items", [])
        if rows:
            contribution = rows[0]
            contribution["status"] = detail.get("status", "pending").upper()
            contribution["mp_payment_id"] = payment_id
            contribution["updated_at"] = now()
            table.put_item(Item=contribution)
            if contribution["status"] == "APPROVED":
                update_pool_total(contribution)
    elif reference.startswith("premium#"):
        user_id = reference.split("#", 2)[1]
        subscription = get_item(f"USER#{user_id}", "SUBSCRIPTION", required=False)
        if subscription:
            subscription["status"] = detail.get("status", "pending")
            subscription["updated_at"] = now()
            table.put_item(Item=subscription)
    return {"accepted": True}


def update_pool_total(contribution: dict[str, Any]) -> None:
    # Idempotency is guaranteed by the MP_EVENT write above.
    result = table.update_item(Key={"pk": f"POOL#{contribution['pool_id']}", "sk": "META"}, UpdateExpression="ADD collected_amount :amount SET updated_at = :now", ExpressionAttributeValues={":amount": Decimal(contribution["amount"]), ":now": now()}, ReturnValues="ALL_NEW")
    pool = result["Attributes"]
    if Decimal(pool["collected_amount"]) >= Decimal(pool["target_amount"]):
        table.update_item(Key={"pk": f"POOL#{contribution['pool_id']}", "sk": "META"}, UpdateExpression="SET #status = :closed", ExpressionAttributeNames={"#status": "status"}, ExpressionAttributeValues={":closed": "GOAL_REACHED"})


def oauth_start(user_id: str) -> dict[str, str]:
    if not MP_OAUTH_CLIENT_ID or not MP_OAUTH_REDIRECT_URI:
        raise ApiError(503, "La vinculación de Mercado Pago no está configurada")
    state = secrets.token_urlsafe(24)
    table.put_item(Item={"pk": f"OAUTH_STATE#{state}", "sk": "META", "user_id": user_id, "ttl": int(time.time()) + 600})
    return {"authorization_url": f"https://auth.mercadopago.com/authorization?client_id={MP_OAUTH_CLIENT_ID}&response_type=code&platform_id=mp&redirect_uri={MP_OAUTH_REDIRECT_URI}&state={state}"}


def oauth_callback(event: dict[str, Any]) -> dict[str, Any]:
    """Exchange one short-lived authorization code and retain only its token."""
    params = event.get("queryStringParameters") or {}
    code, state = params.get("code", ""), params.get("state", "")
    if not code or not state or not MP_OAUTH_CLIENT_SECRET:
        raise ApiError(400, "La autorización de Mercado Pago no es válida")
    state_item = get_item(f"OAUTH_STATE#{state}", "META", required=False)
    if not state_item:
        raise ApiError(400, "La autorización venció o ya fue usada")
    result = requests.post("https://api.mercadopago.com/oauth/token", data={"client_secret": MP_OAUTH_CLIENT_SECRET, "client_id": MP_OAUTH_CLIENT_ID, "grant_type": "authorization_code", "code": code, "redirect_uri": MP_OAUTH_REDIRECT_URI}, timeout=12)
    if result.status_code >= 400:
        raise ApiError(502, "Mercado Pago no pudo autorizar la cuenta")
    authorized = result.json()
    user_id = state_item["user_id"]
    dynamodb.meta.client.transact_write_items(TransactItems=[
        {"Put": {"TableName": TABLE_NAME, "Item": marshal({"pk": f"USER#{user_id}", "sk": "MP_OAUTH", "access_token": authorized["access_token"], "refresh_token": authorized.get("refresh_token", ""), "public_key": authorized.get("public_key", ""), "user_id": authorized.get("user_id", ""), "updated_at": now()})}},
        {"Delete": {"TableName": TABLE_NAME, "Key": marshal({"pk": f"OAUTH_STATE#{state}", "sk": "META"}), "ConditionExpression": "attribute_exists(pk)"}}
    ])
    return {"statusCode": 302, "headers": {"location": f"{FRONTEND_ORIGIN}/settings?mercadopago=connected", "cache-control": "no-store"}, "body": ""}


def marshal(item: dict[str, Any]) -> dict[str, Any]:
    return TypeSerializer().serialize(item)["M"]


def group_bot_config() -> dict[str, str]:
    secret_arn = os.environ.get("DIVI_GROUP_BOT_SECRET_ARN", "").strip()
    if secret_arn:
        raw = boto3.client("secretsmanager").get_secret_value(SecretId=secret_arn)["SecretString"]
        value = json.loads(raw)
        return {"token": value.get("telegram_bot_token", ""), "webhook_secret": value.get("telegram_webhook_secret", "")}
    return {"token": os.environ.get("DIVI_GROUP_BOT_TOKEN", ""), "webhook_secret": os.environ.get("DIVI_GROUP_BOT_WEBHOOK_SECRET", "")}


def _group_bot_reply(chat_id: int, text: str) -> None:
    config = group_bot_config()
    if not config["token"]:
        print("group_bot_reply_skipped: bot token unavailable")
        return
    requests.post(f"https://api.telegram.org/bot{config['token']}/sendMessage", json={"chat_id": chat_id, "text": text}, timeout=8).raise_for_status()


CHANNEL_NAMES = {"telegram": "Telegram", "whatsapp": "WhatsApp"}


def _group_bot_user(external_id: str, channel: str = "telegram") -> str | None:
    identity = get_item(f"EXTERNAL#{channel.upper()}#{external_id}", "META", required=False)
    return str(identity["user_id"]) if identity and identity.get("user_id") else None


def _group_bot_chat_group(chat_id: object, channel: str = "telegram") -> dict[str, Any] | None:
    link = get_item(f"{channel.upper()}_GROUP#{chat_id}", "META", required=False)
    if not link or not link.get("group_id"):
        return None
    return get_item(f"GROUP#{link['group_id']}", "META", required=False)


def _format_group_bot_settlements(group_id: str, user_id: str) -> str:
    result = group_settlements(group_id, user_id)
    members = {str(row["user_id"]): row.get("display_name", "Integrante") for row in list_members(group_id)}
    settlements = result["settlements"]
    if not settlements:
        return "✅ El grupo está saldado."
    lines = ["💸 Saldos sugeridos:"]
    for row in settlements[:10]:
        debtor = members.get(str(row["from_user_id"]), "Integrante")
        creditor = members.get(str(row["to_user_id"]), "Integrante")
        lines.append(f"• {debtor} → {creditor}: ${row['amount']}")
    return "\n".join(lines)


def _format_recent_group_expenses(group_id: str, user_id: str) -> str:
    rows = [row for row in list_group_expenses(group_id, user_id) if not row.get("deleted_at")]
    if not rows:
        return "Todavía no hay gastos en este grupo."
    rows.sort(key=lambda row: str(row.get("created_at", "")), reverse=True)
    lines = ["🧾 Últimos gastos:"]
    for row in rows[:5]:
        lines.append(f"• {row.get('description', 'Gasto')}: ${row.get('amount', '0')} {row.get('currency', 'ARS')}")
    return "\n".join(lines)


def _parse_group_amount(raw: str) -> Decimal:
    try:
        amount = parse_amount_text(raw)
    except (ValueError, ArithmeticError) as exc:
        raise ApiError(400, "Monto inválido. Ejemplo: /gasto 12500,50 Cena") from exc
    if amount <= 0:
        raise ApiError(400, "El monto debe ser mayor a cero")
    return amount


GROUP_BOT_HELP = ("👋 Divi Groups\n\n/vincular CODIGO: vincular tu cuenta (en un chat privado)\n/grupos: listar tus grupos\n"
                  "En un grupo: /grupo NOMBRE para vincularlo, y luego /saldo, /gastos y /gasto MONTO DESCRIPCION.")


GROUP_BOT_HINT = "👋 Hola, soy el bot de Divi. Escribí /ayuda para ver los comandos."


def group_bot_reply_text(channel: str, sender_id: str, chat_id: object, chat_type: str, text: str, display_name: str = "") -> str:
    """One set of commands for every chat app. Returns the text to answer with."""
    command, *arguments = text.split()
    command = command.split("@", 1)[0].lower()
    if command in {"/start", "/help", "/ayuda"}:
        return GROUP_BOT_HELP
    if command == "/vincular" and arguments:
        if chat_type != "private":
            return "Por seguridad, usá /vincular solo en un chat privado con el bot. No compartas códigos de vinculación."
        try:
            args = (arguments[0], sender_id, display_name)
            result = claim_telegram_identity(*args) if channel == "telegram" else claim_telegram_identity(*args, channel=channel)
            return f"✅ Cuenta vinculada. Recuperaste {result['linked_groups']} grupo(s). Volvé a la web y actualizá Mis grupos."
        except ApiError as exc:
            return exc.message
    user_id = _group_bot_user(sender_id, channel)
    if command == "/grupos":
        if not user_id:
            return "Vinculá primero tu cuenta desde un chat privado: /vincular CODIGO."
        rows = table.query(KeyConditionExpression=Key("pk").eq(f"USER#{user_id}") & Key("sk").begins_with("GROUP#")).get("Items", [])
        names = [get_item(f"GROUP#{row['group_id']}", "META", required=False) for row in rows]
        group_names = [str(group.get("name", "Grupo")) for group in names if group]
        return "👥 Tus grupos:\n" + "\n".join(f"• {name}" for name in group_names) if group_names else "No tenés grupos vinculados todavía."
    if command == "/grupo":
        return _link_chat_to_group(channel, user_id, chat_id, chat_type, " ".join(arguments))
    if command in {"/saldo", "/gastos"}:
        group = _group_bot_chat_group(chat_id, channel)
        if not user_id:
            return "Vinculá tu cuenta desde un chat privado con /vincular CODIGO."
        if not group:
            return "Este chat no está vinculado a un grupo de Divi. Usá /grupo NOMBRE."
        try:
            return _format_group_bot_settlements(group["group_id"], user_id) if command == "/saldo" else _format_recent_group_expenses(group["group_id"], user_id)
        except ApiError as exc:
            return exc.message
    if command == "/gasto":
        group = _group_bot_chat_group(chat_id, channel)
        detail = text.partition(" ")[2].strip().split(maxsplit=1)
        if not user_id:
            return "Vinculá tu cuenta desde un chat privado con /vincular CODIGO."
        if not group:
            return "Este chat no está vinculado a un grupo de Divi. Usá /grupo NOMBRE."
        if len(detail) != 2:
            return "Formato: /gasto MONTO DESCRIPCION. Ejemplo: /gasto 12500,50 Cena."
        try:
            amount = _parse_group_amount(detail[0])
            participants = sorted(_expense_member_ids(group["group_id"]))
            create_expense(group["group_id"], user_id, {
                "amount": str(amount), "description": detail[1], "participants": participants,
                "split_method": "equal", "paid_by": user_id,
            })
            return f"✅ Gasto agregado: {detail[1]} · ${amount}. Dividido entre {len(participants)} integrantes."
        except ApiError as exc:
            return exc.message
    return "Comando no reconocido. Usá /ayuda para ver las opciones disponibles."


def _link_chat_to_group(channel: str, user_id: str | None, chat_id: object, chat_type: str, name: str) -> str:
    """Ties a group chat to one of the person's Divi groups, by name. Only members can do it."""
    if not user_id:
        return "Vinculá primero tu cuenta desde un chat privado: /vincular CODIGO."
    if chat_type == "private":
        return "Usá /grupo NOMBRE dentro del chat del grupo que querés vincular."
    if not name.strip():
        return "Formato: /grupo NOMBRE. Ejemplo: /grupo Viaje a Bariloche."
    rows = table.query(KeyConditionExpression=Key("pk").eq(f"USER#{user_id}") & Key("sk").begins_with("GROUP#")).get("Items", [])
    wanted = " ".join(name.split()).casefold()
    matches = []
    for row in rows:
        group = get_item(f"GROUP#{row['group_id']}", "META", required=False)
        if group and " ".join(str(group.get("name", "")).split()).casefold() == wanted:
            matches.append(group)
    if len(matches) != 1:
        return "No encontré un grupo tuyo con ese nombre. Usá /grupos para ver los nombres." if not matches else "Tenés más de un grupo con ese nombre; renombrá uno en la web."
    try:
        table.put_item(Item={"pk": f"{channel.upper()}_GROUP#{chat_id}", "sk": "META", "entity": f"{channel}_group_link",
                             "group_id": matches[0]["group_id"],
                             "linked_by": user_id, "linked_at": now()},
                        ConditionExpression="attribute_not_exists(pk)")
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return "Este chat ya está vinculado a un grupo de Divi."
        raise
    put_audit(user_id, "group_chat.linked", channel)
    return f"✅ Chat vinculado al grupo «{matches[0].get('name', 'Grupo')}». Probá /saldo o /gasto 12500 Cena."


def handle_group_bot_webhook(event: dict[str, Any]) -> dict[str, Any]:
    config = group_bot_config()
    expected = config.get("webhook_secret", "")
    received = (event.get("headers") or {}).get("x-telegram-bot-api-secret-token") or (event.get("headers") or {}).get("X-Telegram-Bot-Api-Secret-Token")
    if not expected or not received or not hmac.compare_digest(expected, received):
        raise ApiError(401, "Webhook no autorizado")
    update = parse_body(event)
    message = update.get("message") or {}
    text = str(message.get("text") or "").strip()
    sender = message.get("from") or {}
    chat = message.get("chat") or {}
    telegram_id, chat_id = str(sender.get("id", "")), chat.get("id")
    if not telegram_id or not chat_id or not text:
        return response(200, {"ok": True})
    reply = group_bot_reply_text("telegram", telegram_id, chat_id, str(chat.get("type") or ""), text, str(sender.get("first_name") or ""))
    _group_bot_reply(int(chat_id), reply)
    return response(200, {"ok": True})


def handle_whatsapp_webhook(event: dict[str, Any]) -> dict[str, Any]:
    """Messages from the WhatsApp sidecar. It signs the body; the answer travels back in the response."""
    secret = os.environ.get("DIVI_WHATSAPP_SHARED_SECRET", "")
    headers = {str(key).lower(): value for key, value in (event.get("headers") or {}).items()}
    raw = event.get("body") or ""
    if event.get("isBase64Encoded"):
        raw = base64.b64decode(raw).decode("utf-8", "replace")
    expected = hmac.new(secret.encode(), raw.encode(), hashlib.sha256).hexdigest() if secret else ""
    received = str(headers.get("x-webhook-signature") or "")
    # Logs say what happened, never what was written: no message text, no names, no numbers.
    if not expected or not received or not hmac.compare_digest(expected, received):
        print(f"whatsapp_rejected: {'secret_not_configured' if not secret else 'missing_signature' if not received else 'bad_signature'}")
        raise ApiError(401, "Webhook no autorizado")
    try:
        payload = json.loads(raw)
    except ValueError:
        raise ApiError(400, "Mensaje inválido") from None
    text = str(payload.get("text") or "").strip()
    sender_id, chat_id = str(payload.get("sender_id") or ""), str(payload.get("chat_id") or "")
    chat_type = "private" if payload.get("chat_type") == "private" else "group"
    if not (sender_id and chat_id):
        print("whatsapp_ignored: incomplete_message")
        return response(200, {"reply": ""})
    if not text.startswith("/"):
        # Not a command: a group is left alone unless the bot was mentioned; a private chat always gets a hint.
        talked_to = chat_type == "private" or bool(payload.get("is_mentioned"))
        print(f"whatsapp_message: chat={chat_type} command=none answered={talked_to}")
        return response(200, {"reply": GROUP_BOT_HINT if talked_to else ""})
    print(f"whatsapp_message: chat={chat_type} command={text.split()[0].split('@', 1)[0].lower()[:20]}")
    reply = group_bot_reply_text("whatsapp", sender_id, chat_id, chat_type, text, str(payload.get("from_name") or ""))
    return response(200, {"reply": reply})


def route(event: dict[str, Any]) -> dict[str, Any]:
    method = event.get("requestContext", {}).get("http", {}).get("method", "").upper()
    path = event.get("rawPath", "")
    if method == "OPTIONS":
        return response(204, {})
    if path == "/v1/webhooks/mercadopago/payments" and method == "POST":
        return response(200, handle_payment_webhook(event, "payment"))
    if path == "/v1/webhooks/mercadopago/subscriptions" and method == "POST":
        return response(200, handle_payment_webhook(event, "subscription"))
    if path == "/v1/mercadopago/oauth/callback" and method == "GET":
        return oauth_callback(event)
    if path == '/v1/integrations/gmail/callback' and method == 'GET':
        params = event.get('queryStringParameters') or {}
        if params.get('error'):
            location = f'{FRONTEND_ORIGIN}/conexiones?gmail=cancelled'
        else:
            try:
                parsed = user_integrations.GmailCallback.model_validate({'state': params.get('state'), 'code': params.get('code')})
                location = f'{FRONTEND_ORIGIN}/conexiones#' + urlencode({'gmail': 'confirm', 'state': parsed.state, 'code': parsed.code})
            except Exception:
                location = f'{FRONTEND_ORIGIN}/conexiones?gmail=error'
        return {'statusCode': 303, 'headers': {'location': location, 'cache-control': 'no-store'}, 'body': ''}
    if path == "/v1/group-bot/telegram" and method == "POST":
        return handle_group_bot_webhook(event)
    if path == "/v1/group-bot/whatsapp" and method == "POST":
        return handle_whatsapp_webhook(event)
    identity = principal(event)
    ensure_profile(identity)
    payload = parse_body(event) if method in {"POST", "PATCH", "PUT"} else {}
    segments = [part for part in path.split("/") if part]
    if path.startswith('/v1/integrations/'):
        try:
            if connections_table is None:
                raise ApiError(503, 'Las conexiones todavía no están habilitadas.')
            if path == '/v1/integrations/status' and method == 'GET':
                return response(200, user_integrations.status(connections_table, identity['user_id']))
            if path == '/v1/integrations/gmail/authorize' and method == 'POST' and not payload:
                return response(200, user_integrations.start_gmail(connections_table, identity['user_id']))
            if path == '/v1/integrations/gmail/confirm' and method == 'POST' and set(payload) == {'state', 'code'}:
                return response(200, user_integrations.finish_gmail(connections_table, identity['user_id'], payload['state'], payload['code']))
            if path == '/v1/integrations/gmail/sync' and method == 'POST' and not payload:
                return response(200, user_integrations.sync_gmail(connections_table, identity['user_id']))
            if path == '/v1/integrations/gmail/expenses' and method == 'GET':
                return response(200, user_integrations.gmail_expenses(connections_table, identity['user_id']))
            if path == '/v1/integrations/binance/connect' and method == 'POST':
                return response(200, user_integrations.connect_binance(connections_table, identity['user_id'], payload))
            if path == '/v1/integrations/binance/balances' and method == 'GET':
                return response(200, user_integrations.binance_balances(connections_table, identity['user_id']))
            if len(segments) == 6 and segments[:4] == ['v1', 'integrations', 'binance', 'movements'] and method == 'GET':
                raw_offset = segments[5]
                if not raw_offset.isdigit() or len(raw_offset) > 7:
                    raise ApiError(400, 'Página de movimientos inválida')
                return response(200, user_integrations.binance_movements(connections_table, identity['user_id'], segments[4], int(raw_offset)))
            if len(segments) == 5 and segments[:4] == ['v1', 'integrations', 'binance', 'trades'] and method == 'GET':
                return response(200, user_integrations.binance_trades(connections_table, identity['user_id'], segments[4]))
            if path in ('/v1/integrations/gmail', '/v1/integrations/binance') and method == 'DELETE':
                return response(200, user_integrations.disconnect(connections_table, identity['user_id'], segments[-1]))
        except ApiError:
            raise
        except user_integrations.IntegrationError as exc:
            raise ApiError(exc.status, exc.message) from None
        except Exception as exc:
            print(f'integration_request_failed: {type(exc).__name__}')
            raise ApiError(503, 'No pudimos completar la conexión. Intentá nuevamente.') from None
        raise ApiError(404, 'Ruta no encontrada')
    if path == "/v1/me":
        if method == "GET": return response(200, ensure_profile(identity))
        if method == "PATCH":
            profile = ensure_profile(identity); profile["display_name"] = str(payload.get("display_name", profile["display_name"]))[:80]; table.put_item(Item=profile); return response(200, profile)
    if path == '/v1/profile/overview' and method == 'GET':
        return response(200, profile_overview(identity))
    if path == '/v1/finance/connection' and method == 'POST':
        return response(201, create_finance_link(identity, payload))
    if path == '/v1/finance/assistant' and method == 'POST':
        return response(200, finance_question(identity, payload))
    if path == "/v1/finance/forecast" and method == "GET":
        return response(200, finance_forecast(identity))
    if path == "/v1/finance/capture/receipt" and method == "POST":
        return response(200, finance_capture_receipt(identity, payload))
    if path == "/v1/finance/capture/voice" and method == "POST":
        return response(200, finance_capture_voice(identity, payload))
    if path == "/v1/finance/capture/voice/save" and method == "POST":
        return response(201, finance_capture_voice_save(identity, payload))
    if path == "/v1/finance/income/analysis" and method == "GET":
        return response(200, finance_income_analysis(identity, event.get("queryStringParameters") or {}))
    if path == "/v1/finance/payslips" and method == "GET":
        return response(200, payslips_list(identity))
    if path == "/v1/finance/payslips" and method == "POST":
        return response(201, payslips_upload(identity, payload))
    if len(segments) == 4 and segments[:3] == ["v1", "finance", "payslips"] and method == "DELETE":
        return response(200, payslips_delete(identity, segments[3]))
    if path == "/v1/finance/investments" and method == "GET":
        return response(200, investments_summary(identity))
    if path == "/v1/finance/investments/import" and method == "POST":
        return response(201, investments_import(identity, payload))
    if path == "/v1/finance/expenses/detail" and method == "GET":
        return response(200, finance_expense_detail(identity, event.get("queryStringParameters") or {}))
    if path == "/v1/finance/corrections" and method == "GET":
        return response(200, corrections_search(identity, event.get("queryStringParameters") or {}))
    if path == "/v1/finance/corrections" and method == "POST":
        return response(200, corrections_save(identity, payload))
    if path == "/v1/finance/corrections/reimbursement" and method == "POST":
        return response(200, corrections_reimburse(identity, payload))
    if path == "/v1/finance/corrections/revert" and method == "POST":
        return response(200, corrections_save(identity, payload, revert=True))
    if path == "/v1/finance/catalog" and method == "POST":
        return response(201, catalog_save(identity, payload))
    if path == "/v1/finance/catalog/delete" and method == "POST":
        return response(200, catalog_save(identity, payload, remove=True))
    if path == "/v1/finance/comparisons" and method == "GET":
        return response(200, finance_comparisons(identity, event.get("queryStringParameters") or {}))
    if path == "/v1/finance/insights" and method == "GET":
        return response(200, finance_insights(identity, event.get("queryStringParameters") or {}))
    if path == "/v1/finance/data/sources" and method == "GET":
        return response(200, finance_data_sources(identity))
    if path == "/v1/finance/data/files" and method == "GET":
        return response(200, finance_data_files(identity))
    if path == "/v1/finance/data/catalog" and method == "GET":
        return response(200, finance_data_catalog(identity))
    if path == "/v1/finance/data/transactions" and method == "GET":
        return response(200, finance_data_transactions(identity, event.get("queryStringParameters") or {}))
    if path == "/v1/alerts/settings" and method == "GET":
        return response(200, alert_settings_get(identity))
    if path == "/v1/alerts/settings" and method == "PUT":
        return response(200, alert_settings_put(identity, payload))
    if path == "/v1/finance/data/preview" and method == "GET":
        return response(200, finance_data_preview(identity, event.get("queryStringParameters") or {}))
    if path == '/v1/finance/income-entries' and method == 'GET':
        return response(200, income_list(identity))
    if path == '/v1/finance/income-entries' and method == 'POST':
        return response(201, income_add(identity, payload))
    if path == '/v1/finance/income-entries/preview' and method == 'POST':
        return response(200, income_preview(identity, payload))
    if len(segments) == 5 and segments[:3] == ['v1', 'finance', 'income-entries'] and method == 'DELETE':
        return response(200, income_delete(identity, segments[3], segments[4]))
    if path == '/v1/finance/balance' and method == 'GET':
        return response(200, finance_balance(identity, event.get('queryStringParameters') or {}))
    if len(segments) == 4 and segments[:3] == ['v1', 'finance', 'income'] and method == 'PUT':
        return response(200, finance_save_income(identity, segments[3], payload))
    if path == "/v1/finance/merchant-mapping/options" and method == "GET":
        return response(200, merchant_mapping_options(identity))
    if path == "/v1/finance/merchant-mapping/candidates" and method == "GET":
        return response(200, merchant_mapping_candidates(identity))
    if path == "/v1/finance/merchant-mapping/suggest" and method == "POST":
        return response(200, suggest_merchant_mapping(identity, payload))
    if path == "/v1/finance/merchant-mapping/save" and method == "POST":
        return response(201, save_merchant_mapping(identity, payload))
    if path == "/v1/identity-links" and method == "POST":
        return response(201, create_identity_link(identity["user_id"]))
    if path == "/v1/groups":
        if method == "GET": return response(200, list_groups(identity["user_id"]))
        if method == "POST": return response(201, create_group(identity["user_id"], payload))
    if len(segments) == 3 and segments[:2] == ['v1', 'groups'] and method == 'PATCH':
        return response(200, update_group_kind(segments[2], identity['user_id'], payload))
    if len(segments) == 4 and segments[:2] == ["v1", "groups"] and segments[3] == "invites" and method == "POST":
        return response(201, create_invite(segments[2], identity["user_id"]))
    if len(segments) == 4 and segments[:2] == ["v1", "invitations"] and segments[3] == "accept" and method == "POST":
        return response(200, accept_invite(segments[2], identity["user_id"]))
    if len(segments) == 4 and segments[:2] == ["v1", "groups"] and segments[3] == "expenses":
        if method == "GET":
            return response(200, list_group_expenses(segments[2], identity["user_id"]))
        if method == "POST": return response(201, create_expense(segments[2], identity["user_id"], payload))
    if len(segments) == 4 and segments[:2] == ["v1", "groups"] and segments[3] == "members" and method == "GET":
        return response(200, list_group_members(segments[2], identity["user_id"]))
    if len(segments) == 5 and segments[:2] == ["v1", "groups"] and segments[3] == "expenses" and method == "PATCH":
        return response(200, update_expense(segments[2], segments[4], identity["user_id"], payload))
    if len(segments) == 4 and segments[:2] == ["v1", "groups"] and segments[3] == "settlements" and method == "GET":
        return response(200, group_settlements(segments[2], identity["user_id"]))
    if len(segments) == 5 and segments[:2] == ["v1", "groups"] and segments[3] == "settlements" and segments[4] == "payments" and method == "POST":
        return response(201, record_settlement_payment(segments[2], identity["user_id"], payload))
    if len(segments) == 4 and segments[:2] == ["v1", "groups"] and segments[3] == "gift-lists":
        if method == "GET": return response(200, list_shared_gift_lists(segments[2], identity["user_id"]))
        if method == "POST": return response(201, create_shared_gift_list(segments[2], identity["user_id"], payload))
    if len(segments) == 5 and segments[:2] == ["v1", "groups"] and segments[3] == "gift-lists" and segments[4] == "link" and method == "POST":
        return response(200, link_shared_gift_list(segments[2], identity["user_id"], str(payload.get("share_code", ""))))
    if len(segments) == 6 and segments[:2] == ["v1", "groups"] and segments[3] == "gift-lists" and segments[5] == "items" and method == "POST":
        return response(201, add_shared_gift_item(segments[2], segments[4], identity["user_id"], payload))
    if len(segments) == 8 and segments[:2] == ["v1", "groups"] and segments[3] == "gift-lists" and segments[5] == "items" and segments[7] == "contributions" and method == "POST":
        return response(201, record_shared_gift_contribution(segments[2], segments[4], segments[6], identity["user_id"], payload))
    if len(segments) == 4 and segments[:2] == ["v1", "groups"] and segments[3] == "events" and method == "POST":
        return response(201, create_event(segments[2], identity["user_id"], payload))
    if len(segments) >= 5 and segments[:2] == ["v1", "groups"] and segments[3] == "events":
        group_id, event_id = segments[2], segments[4]
        if len(segments) == 6 and segments[5] == "wishlist":
            if method == "GET": return response(200, list_wishlist(event_id, group_id, identity["user_id"]))
            if method == "POST": return response(201, create_wishlist_item(event_id, group_id, identity["user_id"], payload))
        if len(segments) == 8 and segments[5] == "wishlist" and segments[7] == "reserve":
            if method == "POST": return response(200, reserve_item(event_id, segments[6], group_id, identity["user_id"]))
            if method == "DELETE": release_item(event_id, segments[6], group_id, identity["user_id"]); return response(204, {})
        if len(segments) == 8 and segments[5] == "wishlist" and segments[7] == "pool" and method == "POST":
            return response(201, create_pool(event_id, segments[6], group_id, identity["user_id"], payload))
    if len(segments) == 4 and segments[:2] == ["v1", "pools"] and segments[3] == "checkout" and method == "POST":
        return response(200, pool_checkout(segments[2], identity["user_id"], payload))
    if path == "/v1/premium/checkout" and method == "POST": return response(200, premium_checkout(identity["user_id"], payload))
    if path == "/v1/mercadopago/oauth/start" and method == "POST": return response(200, oauth_start(identity["user_id"]))
    raise ApiError(404, "Ruta no encontrada")


def lambda_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    try:
        return route(event)
    except ApiError as exc:
        return response(exc.status, {"error": exc.message})
    except Exception as exc:  # Avoid leaking provider or infrastructure detail.
        print(f"Unhandled error: {exc!r}")
        return response(500, {"error": "Ocurrió un error inesperado"})
