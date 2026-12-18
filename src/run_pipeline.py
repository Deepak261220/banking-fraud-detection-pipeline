"""Banking fraud detection pipeline - local runner.

Pure Python (standard library only) implementation of the Bronze-Silver-Gold
design described in README.md. It reads the synthetic sample transactions,
applies Silver cleaning and data quality checks, flags transactions with
transparent fraud rules, builds Gold KPI aggregations, prints a KPI summary,
and writes CSV and JSON outputs to output/.

Usage:
    python3 src/run_pipeline.py
    python3 src/run_pipeline.py --input data/sample/banking_transactions.csv --output-dir output
"""

import argparse
import csv
import json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = PROJECT_ROOT / "data" / "sample" / "banking_transactions.csv"
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "output"

REQUIRED_FIELDS = [
    "transaction_id",
    "customer_id",
    "transaction_date",
    "channel",
    "amount",
    "merchant_category",
    "state",
    "is_fraud",
]

VALID_CHANNELS = {"atm", "card_present", "mobile", "online"}


def fraud_flags(row):
    """Return (flag_names, risk_score) for one cleaned transaction.

    Rules are intentionally simple and explainable so an analyst can audit
    every flag. The labeled is_fraud field is kept separate from rule flags.
    """
    flags = []
    score = 0
    amount = row["amount"]
    if amount >= 500:
        flags.append("high_amount_500_plus")
        score += 50
    if amount >= 300 and row["channel"] in ("online", "mobile"):
        flags.append("remote_high_amount_300_plus")
        score += 30
    if amount >= 400 and row["merchant_category"] in ("electronics", "travel"):
        flags.append("high_risk_category_400_plus")
        score += 20
    return flags, min(score, 100)


def clean_bronze_to_silver(raw_rows):
    """Dedupe, null-check, and type-cast raw Bronze rows into Silver rows."""
    silver = []
    seen_ids = set()
    dq = Counter()

    for raw in raw_rows:
        dq["bronze_rows"] += 1
        row = {k: (v.strip() if isinstance(v, str) else v) for k, v in raw.items()}

        # Null check on required fields.
        if any(row.get(field) in (None, "") for field in REQUIRED_FIELDS):
            dq["dropped_null_required_field"] += 1
            continue

        # Dedupe on the business key.
        if row["transaction_id"] in seen_ids:
            dq["dropped_duplicate_transaction_id"] += 1
            continue
        seen_ids.add(row["transaction_id"])

        # Type casting and value checks.
        try:
            amount = round(float(row["amount"]), 2)
            is_fraud = int(row["is_fraud"])
            txn_date = datetime.strptime(row["transaction_date"], "%Y-%m-%d").date()
        except ValueError:
            dq["dropped_bad_type"] += 1
            continue
        if amount <= 0:
            dq["dropped_non_positive_amount"] += 1
            continue
        if is_fraud not in (0, 1):
            dq["dropped_bad_is_fraud"] += 1
            continue

        channel = row["channel"].lower()
        if channel not in VALID_CHANNELS:
            dq["dropped_unknown_channel"] += 1
            continue

        cleaned = {
            "transaction_id": row["transaction_id"],
            "customer_id": row["customer_id"],
            "transaction_date": txn_date.isoformat(),
            "transaction_month": txn_date.strftime("%Y-%m"),
            "channel": channel,
            "amount": amount,
            "merchant_category": row["merchant_category"].lower(),
            "state": row["state"].upper(),
            "is_fraud": is_fraud,
        }
        flags, score = fraud_flags(cleaned)
        cleaned["fraud_flags"] = ";".join(flags)
        cleaned["flag_count"] = len(flags)
        cleaned["risk_score"] = score
        cleaned["is_rule_flagged"] = 1 if flags else 0
        silver.append(cleaned)

    dq["silver_rows"] = len(silver)
    dq["dropped_total"] = dq["bronze_rows"] - dq["silver_rows"]
    return silver, dict(dq)


def aggregate(silver, key):
    """Gold aggregation grouped by one dimension."""
    groups = defaultdict(list)
    for row in silver:
        groups[row[key]].append(row)
    result = []
    for value in sorted(groups):
        rows = groups[value]
        total = round(sum(r["amount"] for r in rows), 2)
        fraud = [r for r in rows if r["is_fraud"] == 1]
        flagged = [r for r in rows if r["is_rule_flagged"] == 1]
        result.append(
            {
                key: value,
                "transaction_count": len(rows),
                "total_amount": total,
                "avg_amount": round(total / len(rows), 2),
                "labeled_fraud_count": len(fraud),
                "labeled_fraud_amount": round(sum(r["amount"] for r in fraud), 2),
                "rule_flagged_count": len(flagged),
                "rule_flagged_amount": round(sum(r["amount"] for r in flagged), 2),
            }
        )
    return result


def build_kpis(silver, dq):
    total_amount = round(sum(r["amount"] for r in silver), 2)
    fraud = [r for r in silver if r["is_fraud"] == 1]
    flagged = [r for r in silver if r["is_rule_flagged"] == 1]
    dates = [r["transaction_date"] for r in silver]
    return {
        "data_note": "Synthetic sample data - not real banking data",
        "bronze_rows": dq.get("bronze_rows", 0),
        "silver_rows": len(silver),
        "dropped_rows": dq.get("dropped_total", 0),
        "data_quality": dq,
        "total_transactions": len(silver),
        "unique_customers": len({r["customer_id"] for r in silver}),
        "date_min": min(dates) if dates else None,
        "date_max": max(dates) if dates else None,
        "total_amount": total_amount,
        "avg_amount": round(total_amount / len(silver), 2) if silver else 0,
        "max_amount": max((r["amount"] for r in silver), default=0),
        "min_amount": min((r["amount"] for r in silver), default=0),
        "labeled_fraud_count": len(fraud),
        "labeled_fraud_rate_pct": round(100 * len(fraud) / len(silver), 2) if silver else 0,
        "labeled_fraud_amount": round(sum(r["amount"] for r in fraud), 2),
        "rule_flagged_count": len(flagged),
        "rule_flagged_rate_pct": round(100 * len(flagged) / len(silver), 2) if silver else 0,
        "rule_flagged_amount": round(sum(r["amount"] for r in flagged), 2),
        "channels": sorted({r["channel"] for r in silver}),
        "merchant_categories": sorted({r["merchant_category"] for r in silver}),
        "states": sorted({r["state"] for r in silver}),
    }


def write_csv(path, rows, fieldnames):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({name: row.get(name, "") for name in fieldnames})


def main():
    parser = argparse.ArgumentParser(description="Run the banking fraud detection pipeline locally.")
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT, help="Input CSV path")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR, help="Output directory")
    args = parser.parse_args()

    if not args.input.exists():
        raise SystemExit(f"Input file not found: {args.input}")
    args.output_dir.mkdir(parents=True, exist_ok=True)

    # Bronze: read raw rows exactly as landed.
    with args.input.open(newline="", encoding="utf-8") as handle:
        raw_rows = list(csv.DictReader(handle))

    # Silver: cleaning, data quality checks, and fraud rule flags.
    silver, dq = clean_bronze_to_silver(raw_rows)
    silver.sort(key=lambda r: (r["transaction_date"], r["transaction_id"]))

    # Gold: KPI summary and dimensional aggregations.
    kpis = build_kpis(silver, dq)
    by_channel = aggregate(silver, "channel")
    by_category = aggregate(silver, "merchant_category")
    by_state = aggregate(silver, "state")
    by_month = aggregate(silver, "transaction_month")
    flagged = sorted(
        [r for r in silver if r["is_rule_flagged"] == 1],
        key=lambda r: (-r["risk_score"], -r["amount"]),
    )

    silver_fields = [
        "transaction_id", "customer_id", "transaction_date", "transaction_month",
        "channel", "amount", "merchant_category", "state", "is_fraud",
        "fraud_flags", "flag_count", "risk_score", "is_rule_flagged",
    ]
    write_csv(args.output_dir / "silver_transactions.csv", silver, silver_fields)
    write_csv(args.output_dir / "flagged_transactions.csv", flagged, silver_fields)

    gold_fields_tail = [
        "transaction_count", "total_amount", "avg_amount",
        "labeled_fraud_count", "labeled_fraud_amount",
        "rule_flagged_count", "rule_flagged_amount",
    ]
    write_csv(args.output_dir / "gold_by_channel.csv", by_channel, ["channel"] + gold_fields_tail)
    write_csv(args.output_dir / "gold_by_merchant_category.csv", by_category,
              ["merchant_category"] + gold_fields_tail)
    write_csv(args.output_dir / "gold_by_state.csv", by_state, ["state"] + gold_fields_tail)
    write_csv(args.output_dir / "gold_by_month.csv", by_month, ["transaction_month"] + gold_fields_tail)

    summary = {
        "kpis": kpis,
        "by_channel": by_channel,
        "by_merchant_category": by_category,
        "by_state": by_state,
        "by_month": by_month,
    }
    with (args.output_dir / "kpi_summary.json").open("w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
        handle.write("\n")

    print("Banking fraud detection pipeline - local run")
    print("Data note: synthetic sample data - not real banking data")
    print(f"Input: {args.input}")
    print(f"Bronze rows: {kpis['bronze_rows']}")
    print(f"Silver rows: {kpis['silver_rows']} (dropped: {kpis['dropped_rows']})")
    print(f"Total transactions: {kpis['total_transactions']}")
    print(f"Unique customers: {kpis['unique_customers']}")
    print(f"Date range: {kpis['date_min']} to {kpis['date_max']}")
    print(f"Total amount: ${kpis['total_amount']:,.2f}")
    print(f"Average amount: ${kpis['avg_amount']:,.2f}")
    print(f"Max amount: ${kpis['max_amount']:,.2f}")
    print(
        f"Labeled fraud: {kpis['labeled_fraud_count']} "
        f"({kpis['labeled_fraud_rate_pct']:.2f}%), ${kpis['labeled_fraud_amount']:,.2f}"
    )
    print(
        f"Rule-flagged for review: {kpis['rule_flagged_count']} "
        f"({kpis['rule_flagged_rate_pct']:.2f}%), ${kpis['rule_flagged_amount']:,.2f}"
    )
    print("By channel:")
    for row in by_channel:
        print(
            f"  {row['channel']}: {row['transaction_count']} transactions, "
            f"${row['total_amount']:,.2f}, avg ${row['avg_amount']:,.2f}, "
            f"flagged {row['rule_flagged_count']}"
        )
    print(f"Outputs written to: {args.output_dir}")


if __name__ == "__main__":
    main()
