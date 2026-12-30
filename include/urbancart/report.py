"""T7: the daily report that operations reads every morning."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path


def build_report(conn, business_date: dt.date, expected: list[str], files: dict) -> dict:
    """T7. The report dict of DATASET.md §5."""
    expected_sorted = sorted(set(expected))
    expected_set = set(expected_sorted)

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT store_id, rows_loaded, rows_rejected, duplicates
            FROM urbancart.load_audit
            WHERE business_date = %s
            ORDER BY store_id
            """,
            (business_date,),
        )
        audit_rows = cur.fetchall()

        cur.execute(
            """
            SELECT reason, COUNT(*)
            FROM urbancart.rejects
            WHERE business_date = %s
            GROUP BY reason
            ORDER BY reason
            """,
            (business_date,),
        )
        rejects_by_reason = {reason: int(count) for reason, count in cur.fetchall()}

        cur.execute(
            """
            SELECT COALESCE(SUM(net_amount), 0)
            FROM urbancart.daily_store_sales
            WHERE business_date = %s
            """,
            (business_date,),
        )
        net_total = Decimal(cur.fetchone()[0])

    loaded_stores = [store_id for store_id, _, _, _ in audit_rows]
    loaded_set = set(loaded_stores)

    missing_stores = [store_id for store_id in expected_sorted if store_id not in loaded_set]
    ignored_files = sorted(
        Path(path).name for store_id, path in files.items() if store_id not in expected_set
    )

    return {
        "business_date": business_date.isoformat(),
        "expected_stores": expected_sorted,
        "loaded_stores": loaded_stores,
        "missing_stores": missing_stores,
        "ignored_files": ignored_files,
        "rows_loaded": sum(int(r[1]) for r in audit_rows),
        "rows_rejected": sum(int(r[2]) for r in audit_rows),
        "duplicates": sum(int(r[3]) for r in audit_rows),
        "rejects_by_reason": rejects_by_reason,
        "net_amount": f"{net_total:.2f}",
    }