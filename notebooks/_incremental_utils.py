# Databricks notebook source
from calendar import monthrange
from datetime import date, datetime, timedelta, timezone
import hashlib


def sha256_hex(content):
    return hashlib.sha256(content).hexdigest()


def _as_datetime(value):
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _is_due(value, now, interval_days):
    timestamp = _as_datetime(value)
    if timestamp is None:
        return True
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    current = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    return current - timestamp >= timedelta(days=interval_days)


def ibge_years_to_process(
    start_year,
    end_year,
    checkpoints,
    now,
    reconcile_days,
    requested_year=None,
    full_reconcile=False,
):
    if reconcile_days <= 0:
        raise ValueError("A periodicidade de reconciliação deve ser positiva.")
    if start_year > end_year:
        raise ValueError("O ano inicial deve anteceder o ano final.")
    years = list(range(start_year, end_year + 1))
    if requested_year is not None:
        year = int(requested_year)
        if year not in years:
            raise ValueError(f"Ano IBGE {year} fora do intervalo configurado.")
        return [year]

    pending = []
    for year in years:
        state = checkpoints.get(str(year), {})
        if (
            full_reconcile
            or state.get("status") != "success"
            or _is_due(state.get("last_reconciled_at"), now, reconcile_days)
        ):
            pending.append(year)
    return pending


def _month_index(year, month):
    return year * 12 + month - 1


def bcb_months_to_process(
    start_year,
    start_month,
    end_year,
    end_month,
    checkpoints,
    now,
    lookback_months,
    reconcile_days,
    requested_period=None,
    full_reconcile=False,
):
    if lookback_months <= 0:
        raise ValueError("A janela de lookback deve conter ao menos um mês.")
    if reconcile_days <= 0:
        raise ValueError("A periodicidade de reconciliação deve ser positiva.")
    if not 1 <= start_month <= 12 or not 1 <= end_month <= 12:
        raise ValueError("Meses BCB devem estar entre 1 e 12.")
    start = _month_index(start_year, start_month)
    end = _month_index(end_year, end_month)
    if start > end:
        raise ValueError("O período inicial BCB deve anteceder o período final.")
    periods = []
    for index in range(start, end + 1):
        year, month_zero = divmod(index, 12)
        periods.append((year, month_zero + 1))

    current_index = _month_index(now.year, now.month)
    if requested_period:
        year_text, month_text = requested_period.split("-")
        requested = (int(year_text), int(month_text))
        if requested not in periods:
            raise ValueError(f"Período BCB {requested_period} fora do intervalo.")
        if _month_index(*requested) > current_index:
            raise ValueError(
                f"Período BCB {requested_period} ainda não está disponível."
            )
        return [requested]

    selected = []
    for year, month in periods:
        if _month_index(year, month) > current_index:
            continue
        key = f"{year:04d}-{month:02d}"
        state = checkpoints.get(key, {})
        is_recent = 0 <= current_index - _month_index(year, month) < lookback_months
        is_missing = state.get("status") != "success"
        is_reconciliation_due = _is_due(
            state.get("last_reconciled_at"), now, reconcile_days
        )
        if full_reconcile or is_recent or is_missing or is_reconciliation_due:
            selected.append((year, month))
    return selected


def last_day_of_month(year, month):
    return date(year, month, monthrange(year, month)[1])


def bcb_query_end_date(year, month, now):
    today = now.date() if isinstance(now, datetime) else now
    month_start = date(year, month, 1)
    if today < month_start:
        raise ValueError(
            f"Período BCB {year:04d}-{month:02d} ainda não está disponível."
        )
    return min(last_day_of_month(year, month), today)


def bcb_fallback_end_date(year, month, end_date):
    previous_day = end_date - timedelta(days=1)
    if previous_day < date(year, month, 1):
        raise ValueError(
            f"BCB retornou HTTP 304 para {year:04d}-{month:02d}; "
            "não há um dia anterior para consultar dentro do mês."
        )
    return previous_day
