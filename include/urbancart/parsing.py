"""T3: parse the POS values. Every function raises ValueError for a value it can't accept."""
from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Tashkent")

_ISO_TS_RE = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:[Zz]|[+-][0-9]{2}:[0-9]{2})?"
)
_EU_TS_RE = re.compile(
    r"[0-9]{2}\.[0-9]{2}\.[0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2}"
)
_NUMBER_RE = re.compile(r"-?[0-9]+(?:[.,][0-9]+)?")


def parse_sold_at(text: str) -> dt.datetime:
    """'2026-12-05 14:40:47', '05.12.2026 14:40:47' (Tashkent), '2026-12-05T09:40:47Z',
    '2026-12-05T14:40:47+05:00'  ->  timezone-aware datetime in Asia/Tashkent."""
    s = text.strip()

    if _ISO_TS_RE.fullmatch(s):
        iso = s[:-1] + "+00:00" if s[-1] in ("Z", "z") else s
        ts = dt.datetime.fromisoformat(iso)
        return ts.replace(tzinfo=TZ) if ts.tzinfo is None else ts.astimezone(TZ)

    if _EU_TS_RE.fullmatch(s):
        return dt.datetime.strptime(s, "%d.%m.%Y %H:%M:%S").replace(tzinfo=TZ)

    raise ValueError(f"Invalid sold_at timestamp: {text!r}")


def business_date_of(ts: dt.datetime) -> dt.date:
    """The business day of a timestamp: it runs from 04:00 to 03:59:59 next day, Tashkent time."""
    if ts.tzinfo is None:
        raise ValueError(f"Expected timezone-aware datetime, got {ts!r}")
    return (ts.astimezone(TZ) - dt.timedelta(hours=4)).date()


def parse_decimal(text: str) -> Decimal:
    """'12500' -> 12500, '0,848' -> 0.848, '-2' -> -2. Anything else -> ValueError."""
    if not _NUMBER_RE.fullmatch(text):
        raise ValueError(f"Invalid number: {text!r}")
    return Decimal(text.replace(",", "."))


def parse_qty(text: str, unit: str) -> Decimal:
    """Not 0; a whole number when unit == 'pcs'. Negative = refund."""
    value = parse_decimal(text)
    if value == 0:
        raise ValueError(f"qty cannot be 0: {text!r}")
    if unit == "pcs" and value != value.to_integral_value():
        raise ValueError(f"qty must be a whole number for pcs: {text!r}")
    return value


def parse_price(text: str) -> Decimal:
    """Greater than 0."""
    value = parse_decimal(text)
    if value <= 0:
        raise ValueError(f"unit_price must be > 0: {text!r}")
    return value


def parse_discount(text: str) -> Decimal:
    """'' -> 0, '0.15' / '0,15' / '15%' -> 0.15. Must be >= 0 and < 1."""
    if text == "":
        return Decimal("0")

    if text.endswith("%"):
        value = parse_decimal(text[:-1]) / Decimal("100")
    else:
        value = parse_decimal(text)

    if value < 0 or value >= 1:
        raise ValueError(f"discount must be in [0, 1): {text!r}")
    return value