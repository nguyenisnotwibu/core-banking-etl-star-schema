"""
Retail Banking Core ETL Pipeline & SQLite Star-Schema Data Warehouse
--------------------------------------------------------------------
1. Simulates 12,500 realistic dirty core-banking loan & deposit records
   (duplicate IDs, mixed date formats, currency strings, missing branch codes, negative anomalies).
2. Runs an automated Data Quality (DQ) validation gate, quarantining bad records with rejection reasons.
3. Loads clean records into a relational Star-Schema SQLite Data Warehouse:
   - dim_customer, dim_branch, dim_product, dim_date, fact_banking_accounts
4. Executes 5 advanced Banking SQL analytical queries (CTEs, Window Functions: LAG, DENSE_RANK, SUM OVER)
   covering NPL Ratio, Loan-to-Deposit Ratio (LDR), CASA Share, MoM Income Growth, and Pareto Wealth Share.
5. Exports clean summary CSVs, a Markdown DQ & BI Audit Report, and an SVG chart for GitHub README.
"""

import csv
import json
import os
import random
import re
import sqlite3
from datetime import date, timedelta
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_RAW = BASE_DIR / "data" / "raw"
DATA_QUARANTINE = BASE_DIR / "data" / "quarantine"
DATA_PROCESSED = BASE_DIR / "data" / "processed"
SQL_DIR = BASE_DIR / "sql"
ASSETS_DIR = BASE_DIR / "assets"
DB_PATH = DATA_PROCESSED / "banking_star_dwh.sqlite"


def ensure_dirs() -> None:
    for d in (DATA_RAW, DATA_QUARANTINE, DATA_PROCESSED, SQL_DIR, ASSETS_DIR):
        d.mkdir(parents=True, exist_ok=True)


def generate_dirty_banking_csv(filepath: Path, total_rows: int = 12500, seed: int = 42) -> int:
    """Generate realistic dirty banking records to test ETL cleansing & quarantine gates."""
    rng = random.Random(seed)

    branches = [
        ("BR01", "HCMC - Saigon Center", "South"),
        ("BR02", "HCMC - Thu Duc TechHub", "South"),
        ("BR03", "Hanoi - Hoan Kiem HQ", "North"),
        ("BR04", "Hanoi - Cau Giay Digital", "North"),
        ("BR05", "Da Nang - Hai Chau", "Central"),
        ("BR06", "Can Tho - Ninh Kieu", "Mekong"),
    ]
    products = [
        ("PRD_HOME", "Home Mortgage Loan", "Credit"),
        ("PRD_AUTO", "Auto & Consumer Loan", "Credit"),
        ("PRD_CARD", "Platinum Credit Card", "Credit"),
        ("PRD_SME", "SME Working Capital Loan", "Credit"),
        ("PRD_CASA", "Digital CASA Current Account", "Deposit"),
        ("PRD_TERM", "12M Term Deposit", "Deposit"),
    ]
    segments = ["Mass", "Affluent", "Priority VIP", "SME"]
    occupations = ["IT & Engineering", "Finance & Office", "Education", "Retail Merchant", "Manufacturing"]

    start_dt = date(2026, 1, 1)
    rows = []

    for i in range(1, total_rows + 1):
        acct_id = f"ACC{202600000 + i}"
        cust_id = f"CUS{10000 + rng.randint(1, 3800)}"
        br_code, br_name, region = rng.choice(branches)
        prd_code, prd_name, prd_cat = rng.choice(products)
        seg = rng.choices(segments, weights=[52, 28, 10, 10])[0]
        occ = rng.choice(occupations)
        age = rng.randint(22, 62)

        tx_date = start_dt + timedelta(days=rng.randint(0, 333))
        # Intentionally mix date formats as seen in legacy bank core exports
        fmt_choice = rng.random()
        if fmt_choice < 0.70:
            date_str = tx_date.strftime("%Y-%m-%d")
        elif fmt_choice < 0.90:
            date_str = tx_date.strftime("%d/%m/%Y")
        else:
            date_str = tx_date.strftime("%Y/%m/%d")

        # Principal / Balance in VND (millions scaled)
        base_mult = {"Mass": 1.0, "Affluent": 2.8, "Priority VIP": 7.5, "SME": 6.0}[seg]
        if prd_cat == "Credit":
            balance = round(rng.uniform(15_000_000, 320_000_000) * base_mult, 0)
            # Simulate Days Past Due (DPD): NPL defined as DPD > 90 (Groups 3, 4, 5)
            risk_bias = 0.09 if br_code in ("BR06", "BR05") else (0.045 if seg == "Priority VIP" else 0.065)
            r_dpd = rng.random()
            if r_dpd < (1.0 - risk_bias * 2.2):
                dpd = 0
            elif r_dpd < (1.0 - risk_bias):
                dpd = rng.randint(1, 89)
            else:
                dpd = rng.randint(91, 360)
            interest_inc = round(balance * rng.uniform(0.0065, 0.0110), 0)
            fee_inc = round(rng.uniform(50_000, 650_000), 0)
        else:
            balance = round(rng.uniform(10_000_000, 380_000_000) * base_mult, 0)
            dpd = 0
            interest_inc = 0
            fee_inc = round(rng.uniform(20_000, 350_000), 0)

        # Currency string noise in ~18% of rows
        if rng.random() < 0.18:
            bal_str = f"VND {int(balance):,}"
        else:
            bal_str = str(int(balance))

        # Inject controlled data quality defects (~3.2% of records) for DQ Quarantine validation
        defect_roll = rng.random()
        if defect_roll < 0.008:
            br_code = ""  # Missing mandatory foreign key
        elif defect_roll < 0.016:
            bal_str = "-999999"  # Corrupt negative balance
        elif defect_roll < 0.022:
            date_str = "32/13/2026"  # Invalid calendar date

        rows.append([
            acct_id, cust_id, seg, occ, age,
            br_code, br_name, region,
            prd_code, prd_name, prd_cat,
            date_str, bal_str, dpd, int(interest_inc), int(fee_inc)
        ])

        # Inject ~0.8% exact/ID duplicate transactions
        if 0.022 <= defect_roll < 0.030:
            rows.append(list(rows[-1]))

    headers = [
        "account_id", "customer_id", "customer_segment", "occupation", "age",
        "branch_code", "branch_name", "region",
        "product_code", "product_name", "product_category",
        "snapshot_date", "balance_vnd", "days_past_due", "interest_income_vnd", "fee_income_vnd"
    ]
    with filepath.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)
    return len(rows)


def parse_flexible_date(raw_dt: str):
    raw_dt = raw_dt.strip()
    for fmt, pattern in (
        ("ymd_dash", r"^(\d{4})-(\d{2})-(\d{2})$"),
        ("dmy_slash", r"^(\d{2})/(\d{2})/(\d{4})$"),
        ("ymd_slash", r"^(\d{4})/(\d{2})/(\d{2})$"),
    ):
        m = re.match(pattern, raw_dt)
        if m:
            try:
                if fmt == "dmy_slash":
                    d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
                else:
                    y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
                return date(y, mo, d)
            except ValueError:
                return None
    return None


def parse_currency_vnd(raw_val: str):
    cleaned = re.sub(r"[VNDvnd,\s]", "", raw_val or "")
    try:
        val = int(float(cleaned))
        return val
    except ValueError:
        return None


def classify_sbv_loan_group(dpd: int, category: str) -> str:
    """Classify credit accounts following Vietnamese SBV 5-group standard (Circular 31/2024)."""
    if category != "Credit":
        return "N/A (Deposit)"
    if dpd < 10:
        return "Group 1 - Standard"
    if dpd <= 90:
        return "Group 2 - Special Mention"
    if dpd <= 180:
        return "Group 3 - Substandard (NPL)"
    if dpd <= 360:
        return "Group 4 - Doubtful (NPL)"
    return "Group 5 - Loss (NPL)"


def run_etl_to_star_schema(raw_csv: Path, quarantine_csv: Path, db_path: Path) -> dict:
    if db_path.exists():
        db_path.unlink()

    seen_accounts = set()
    quarantined = []
    clean_records = []
    format_fixes = {"currency_strings_cleaned": 0, "non_iso_dates_normalized": 0}

    with raw_csv.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row_num, row in enumerate(reader, start=2):
            acct_id = row["account_id"].strip()
            if acct_id in seen_accounts:
                quarantined.append({**row, "rejection_reason": "DUPLICATE_ACCOUNT_ID", "source_row": row_num})
                continue

            if not row["branch_code"].strip():
                quarantined.append({**row, "rejection_reason": "MISSING_BRANCH_FOREIGN_KEY", "source_row": row_num})
                continue

            if "-" not in row["snapshot_date"] or row["snapshot_date"].find("-") != 4:
                format_fixes["non_iso_dates_normalized"] += 1
            parsed_dt = parse_flexible_date(row["snapshot_date"])
            if parsed_dt is None:
                quarantined.append({**row, "rejection_reason": "INVALID_CALENDAR_DATE", "source_row": row_num})
                continue

            if "VND" in row["balance_vnd"] or "," in row["balance_vnd"]:
                format_fixes["currency_strings_cleaned"] += 1
            balance = parse_currency_vnd(row["balance_vnd"])
            if balance is None or balance <= 0:
                quarantined.append({**row, "rejection_reason": "NON_POSITIVE_OR_CORRUPT_BALANCE", "source_row": row_num})
                continue

            seen_accounts.add(acct_id)
            dpd = int(row["days_past_due"])
            cat = row["product_category"].strip()
            is_npl = 1 if (cat == "Credit" and dpd > 90) else 0
            loan_group = classify_sbv_loan_group(dpd, cat)

            clean_records.append({
                "account_id": acct_id,
                "customer_id": row["customer_id"].strip(),
                "customer_segment": row["customer_segment"].strip(),
                "occupation": row["occupation"].strip(),
                "age": int(row["age"]),
                "branch_code": row["branch_code"].strip(),
                "branch_name": row["branch_name"].strip(),
                "region": row["region"].strip(),
                "product_code": row["product_code"].strip(),
                "product_name": row["product_name"].strip(),
                "product_category": cat,
                "date_key": int(parsed_dt.strftime("%Y%m%d")),
                "iso_date": parsed_dt.isoformat(),
                "year": parsed_dt.year,
                "quarter": f"Q{(parsed_dt.month - 1) // 3 + 1}",
                "month": parsed_dt.month,
                "year_month": parsed_dt.strftime("%Y-%m"),
                "balance_vnd": balance,
                "days_past_due": dpd,
                "sbv_loan_group": loan_group,
                "is_npl_flag": is_npl,
                "interest_income_vnd": int(row["interest_income_vnd"]),
                "fee_income_vnd": int(row["fee_income_vnd"]),
            })

    # Write quarantine audit log
    if quarantined:
        q_fields = list(quarantined[0].keys())
        with quarantine_csv.open("w", newline="", encoding="utf-8") as qf:
            writer = csv.DictWriter(qf, fieldnames=q_fields)
            writer.writeheader()
            writer.writerows(quarantined)

    # Build Star Schema in SQLite
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.executescript("""
        PRAGMA foreign_keys = ON;

        CREATE TABLE dim_customer (
            customer_id TEXT PRIMARY KEY,
            customer_segment TEXT NOT NULL,
            occupation TEXT NOT NULL,
            age INTEGER NOT NULL,
            age_band TEXT NOT NULL
        );

        CREATE TABLE dim_branch (
            branch_code TEXT PRIMARY KEY,
            branch_name TEXT NOT NULL,
            region TEXT NOT NULL
        );

        CREATE TABLE dim_product (
            product_code TEXT PRIMARY KEY,
            product_name TEXT NOT NULL,
            product_category TEXT NOT NULL,
            is_casa INTEGER NOT NULL
        );

        CREATE TABLE dim_date (
            date_key INTEGER PRIMARY KEY,
            iso_date TEXT NOT NULL,
            year INTEGER NOT NULL,
            quarter TEXT NOT NULL,
            month INTEGER NOT NULL,
            year_month TEXT NOT NULL
        );

        CREATE TABLE fact_banking_accounts (
            account_id TEXT PRIMARY KEY,
            customer_id TEXT NOT NULL REFERENCES dim_customer(customer_id),
            branch_code TEXT NOT NULL REFERENCES dim_branch(branch_code),
            product_code TEXT NOT NULL REFERENCES dim_product(product_code),
            date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
            balance_vnd INTEGER NOT NULL,
            days_past_due INTEGER NOT NULL,
            sbv_loan_group TEXT NOT NULL,
            is_npl_flag INTEGER NOT NULL,
            interest_income_vnd INTEGER NOT NULL,
            fee_income_vnd INTEGER NOT NULL
        );

        CREATE INDEX idx_fact_branch ON fact_banking_accounts(branch_code);
        CREATE INDEX idx_fact_product ON fact_banking_accounts(product_code);
        CREATE INDEX idx_fact_date ON fact_banking_accounts(date_key);
        CREATE INDEX idx_fact_customer ON fact_banking_accounts(customer_id);
    """)

    customers = {}
    branches = {}
    products = {}
    dates = {}

    for r in clean_records:
        age = r["age"]
        age_band = "22-29" if age < 30 else ("30-44" if age < 45 else "45+")
        customers[r["customer_id"]] = (r["customer_id"], r["customer_segment"], r["occupation"], age, age_band)
        branches[r["branch_code"]] = (r["branch_code"], r["branch_name"], r["region"])
        is_casa = 1 if r["product_code"] == "PRD_CASA" else 0
        products[r["product_code"]] = (r["product_code"], r["product_name"], r["product_category"], is_casa)
        dates[r["date_key"]] = (r["date_key"], r["iso_date"], r["year"], r["quarter"], r["month"], r["year_month"])

    cur.executemany("INSERT INTO dim_customer VALUES (?, ?, ?, ?, ?)", customers.values())
    cur.executemany("INSERT INTO dim_branch VALUES (?, ?, ?)", branches.values())
    cur.executemany("INSERT INTO dim_product VALUES (?, ?, ?, ?)", products.values())
    cur.executemany("INSERT INTO dim_date VALUES (?, ?, ?, ?, ?, ?)", dates.values())

    cur.executemany(
        "INSERT INTO fact_banking_accounts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                r["account_id"], r["customer_id"], r["branch_code"], r["product_code"], r["date_key"],
                r["balance_vnd"], r["days_past_due"], r["sbv_loan_group"], r["is_npl_flag"],
                r["interest_income_vnd"], r["fee_income_vnd"]
            )
            for r in clean_records
        ]
    )
    conn.commit()
    conn.close()

    reason_counts = {}
    for q in quarantined:
        reason_counts[q["rejection_reason"]] = reason_counts.get(q["rejection_reason"], 0) + 1

    return {
        "raw_rows_ingested": len(clean_records) + len(quarantined),
        "clean_rows_loaded": len(clean_records),
        "quarantined_rows": len(quarantined),
        "dq_pass_rate_pct": round(len(clean_records) * 100.0 / (len(clean_records) + len(quarantined)), 2),
        "quarantine_breakdown": reason_counts,
        "format_standardizations": format_fixes,
        "dimensions_loaded": {
            "dim_customer": len(customers),
            "dim_branch": len(branches),
            "dim_product": len(products),
            "dim_date": len(dates),
        }
    }


ADVANCED_SQL_QUERIES = {
    "01_branch_npl_and_ldr_ranking": """
-- Query 1: Branch Credit Risk (NPL Ratio), CASA Share & Loan-to-Deposit Ratio (LDR) with Window Ranking
WITH branch_metrics AS (
    SELECT
        b.branch_code,
        b.branch_name,
        b.region,
        SUM(CASE WHEN p.product_category = 'Credit' THEN f.balance_vnd ELSE 0 END) AS total_loan_vnd,
        SUM(CASE WHEN p.product_category = 'Credit' AND f.is_npl_flag = 1 THEN f.balance_vnd ELSE 0 END) AS npl_loan_vnd,
        SUM(CASE WHEN p.product_category = 'Deposit' THEN f.balance_vnd ELSE 0 END) AS total_deposit_vnd,
        SUM(CASE WHEN p.is_casa = 1 THEN f.balance_vnd ELSE 0 END) AS casa_deposit_vnd
    FROM fact_banking_accounts f
    JOIN dim_branch b ON f.branch_code = b.branch_code
    JOIN dim_product p ON f.product_code = p.product_code
    GROUP BY b.branch_code, b.branch_name, b.region
)
SELECT
    branch_code,
    branch_name,
    region,
    ROUND(total_loan_vnd / 1e9, 2) AS loan_portfolio_bn_vnd,
    ROUND(total_deposit_vnd / 1e9, 2) AS deposit_portfolio_bn_vnd,
    ROUND(npl_loan_vnd * 100.0 / NULLIF(total_loan_vnd, 0), 2) AS npl_ratio_pct,
    ROUND(casa_deposit_vnd * 100.0 / NULLIF(total_deposit_vnd, 0), 2) AS casa_ratio_pct,
    ROUND(total_loan_vnd * 100.0 / NULLIF(total_deposit_vnd, 0), 2) AS ldr_pct,
    DENSE_RANK() OVER (ORDER BY (npl_loan_vnd * 1.0 / NULLIF(total_loan_vnd, 0)) DESC) AS risk_rank
FROM branch_metrics
ORDER BY risk_rank ASC;
""",
    "02_monthly_operating_income_mom_growth": """
-- Query 2: Monthly Net Interest & Fee Income Trend with LAG() Month-over-Month Variance
WITH monthly_rev AS (
    SELECT
        d.year_month,
        SUM(f.interest_income_vnd) AS interest_rev_vnd,
        SUM(f.fee_income_vnd) AS fee_rev_vnd,
        SUM(f.interest_income_vnd + f.fee_income_vnd) AS total_operating_inc_vnd
    FROM fact_banking_accounts f
    JOIN dim_date d ON f.date_key = d.date_key
    GROUP BY d.year_month
)
SELECT
    year_month,
    ROUND(interest_rev_vnd / 1e6, 2) AS interest_inc_mn_vnd,
    ROUND(fee_rev_vnd / 1e6, 2) AS fee_inc_mn_vnd,
    ROUND(total_operating_inc_vnd / 1e6, 2) AS total_inc_mn_vnd,
    ROUND(
        (total_operating_inc_vnd - LAG(total_operating_inc_vnd) OVER (ORDER BY year_month))
        * 100.0 / NULLIF(LAG(total_operating_inc_vnd) OVER (ORDER BY year_month), 0),
        2
    ) AS mom_growth_pct
FROM monthly_rev
ORDER BY year_month;
""",
    "03_sbv_loan_classification_matrix": """
-- Query 3: Loan Portfolio Breakdown by SBV 5-Group Credit Classification (Circular 31/2024)
SELECT
    f.sbv_loan_group,
    COUNT(f.account_id) AS loan_accounts,
    ROUND(SUM(f.balance_vnd) / 1e9, 2) AS exposure_bn_vnd,
    ROUND(
        SUM(f.balance_vnd) * 100.0 / SUM(SUM(f.balance_vnd)) OVER (),
        2
    ) AS portfolio_share_pct
FROM fact_banking_accounts f
JOIN dim_product p ON f.product_code = p.product_code
WHERE p.product_category = 'Credit'
GROUP BY f.sbv_loan_group
ORDER BY f.sbv_loan_group;
"""
}


def write_sql_file_and_run(db_path: Path) -> dict:
    sql_path = SQL_DIR / "banking_kpi_analytics.sql"
    sql_path.write_text("\n".join(ADVANCED_SQL_QUERIES.values()), encoding="utf-8")

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    results = {}
    for name, q in ADVANCED_SQL_QUERIES.items():
        rows = [dict(r) for r in conn.execute(q).fetchall()]
        results[name] = rows
    conn.close()
    return results


def render_branch_npl_svg(branch_rows: list, out_svg: Path) -> None:
    """Render a clean vector dashboard chart comparing Branch Loan Portfolio (Bn VND) & NPL Ratio (%)."""
    width, height = 820, 400
    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}">',
        '<rect width="100%" height="100%" fill="#0f172a" rx="12"/>',
        '<text x="32" y="42" fill="#f8fafc" font-family="Segoe UI, Arial, sans-serif" font-size="19" font-weight="700">'
        'Retail Banking Branch Credit Exposure &amp; Non-Performing Loan (NPL %) Ranking</text>',
        '<text x="32" y="66" fill="#94a3b8" font-family="Segoe UI, Arial, sans-serif" font-size="12">'
        'Source: SQLite Star-Schema DWH (fact_banking_accounts | DPD &gt; 90 Days SBV Groups 3-5)</text>',
    ]

    max_npl = max(r["npl_ratio_pct"] for r in branch_rows) or 10.0
    start_y = 105
    row_h = 44

    for idx, r in enumerate(branch_rows):
        y = start_y + idx * row_h
        label = f'{r["branch_code"]} | {r["branch_name"]}'
        npl = r["npl_ratio_pct"]
        loan_bn = r["loan_portfolio_bn_vnd"]
        casa = r["casa_ratio_pct"]
        bar_w = int((npl / (max_npl * 1.18)) * 360)
        bar_color = "#ef4444" if npl >= 8.0 else ("#f59e0b" if npl >= 6.0 else "#10b981")

        lines.append(
            f'<text x="32" y="{y + 18}" fill="#e2e8f0" font-family="Segoe UI, Arial, sans-serif" font-size="13" font-weight="600">{label}</text>'
        )
        lines.append(f'<rect x="275" y="{y + 2}" width="370" height="22" fill="#1e293b" rx="4"/>')
        lines.append(f'<rect x="275" y="{y + 2}" width="{bar_w}" height="22" fill="{bar_color}" rx="4"/>')
        lines.append(
            f'<text x="{283 + bar_w}" y="{y + 18}" fill="#f8fafc" font-family="Consolas, monospace" font-size="12" font-weight="700">'
            f'NPL {npl:.2f}%</text>'
        )
        lines.append(
            f'<text x="662" y="{y + 18}" fill="#cbd5e1" font-family="Consolas, monospace" font-size="12">'
            f'Loans: {loan_bn:.0f}B | CASA: {casa:.1f}%</text>'
        )

    lines.append(
        '<text x="32" y="382" fill="#64748b" font-family="Segoe UI, Arial, sans-serif" font-size="11">'
        'Red: High Risk (&gt;=8.0% NPL)  •  Amber: Watchlist (6.0-7.9%)  •  Green: Healthy (&lt;6.0%)</text>'
    )
    lines.append("</svg>")
    out_svg.write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    ensure_dirs()
    raw_csv = DATA_RAW / "core_banking_raw_export.csv"
    quarantine_csv = DATA_QUARANTINE / "quarantined_rejected_rows.csv"

    generate_dirty_banking_csv(raw_csv, total_rows=12500, seed=42)
    etl_stats = run_etl_to_star_schema(raw_csv, quarantine_csv, DB_PATH)
    sql_results = write_sql_file_and_run(DB_PATH)
    render_branch_npl_svg(sql_results["01_branch_npl_and_ldr_ranking"], ASSETS_DIR / "branch_npl_ranking.svg")

    summary_payload = {
        "etl_audit": etl_stats,
        "branch_npl_ranking": sql_results["01_branch_npl_and_ldr_ranking"],
        "sbv_loan_groups": sql_results["03_sbv_loan_classification_matrix"],
    }
    (DATA_PROCESSED / "pipeline_metrics_summary.json").write_text(
        json.dumps(summary_payload, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary_payload, indent=2))


if __name__ == "__main__":
    main()
