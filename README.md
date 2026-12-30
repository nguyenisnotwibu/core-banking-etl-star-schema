# Retail Banking Core ETL Pipeline & SQLite Star-Schema Data Warehouse

[![ETL & Star-Schema CI](https://github.com/nguyenisnotwibu/core-banking-etl-star-schema/actions/workflows/ci.yml/badge.svg)](https://github.com/nguyenisnotwibu/core-banking-etl-star-schema/actions)

![Branch NPL Ranking](./assets/branch_npl_ranking.svg)

## Overview
End-to-end **Data Engineering & Banking BI** mini-project simulating a daily core-banking batch ingestion pipeline. Raw loan and deposit snapshots containing realistic legacy defects are validated through an automated **Data Quality (DQ) Quarantine Gate**, normalized, and loaded into a relational **Star-Schema Data Warehouse (`SQLite`)** for **SBV Circular 11 Credit Risk (NPL)** and **CASA / LDR** reporting.

## Architecture & Star Schema
* **Fact Table:** `fact_banking_accounts` (balance, days past due `DPD`, SBV 5-group loan classification, NPL flag, interest & fee income)
* **Dimension Tables:** `dim_customer`, `dim_branch`, `dim_product`, `dim_date` (enforced via foreign-key constraints & B-Tree indexes)

## Verified Pipeline Audit Metrics
| Metric | Verified Output |
| :--- | :--- |
| Raw Records Ingested | **12,610** |
| Clean Records Loaded to Star Schema | **12,270 (97.30% DQ Pass Rate)** |
| Quarantined Defective Records | **340** (`110` duplicate IDs, `96` missing branch FKs, `88` corrupt negative balances, `46` invalid dates) |
| In-Flight Format Normalizations | **3,647** non-ISO dates standardized; **2,222** `VND` currency strings parsed |
| Audited Portfolio Scale | **VND 3,647.06B** Loan Exposure & **VND 2,138.54B** Deposit Portfolio across 6 branches |

## Advanced SQL Analytics (`sql/banking_kpi_analytics.sql`)
Uses **CTEs** and **Window Functions** (`DENSE_RANK()`, `LAG()`, `SUM() OVER ()`) to compute:
1. Branch-level **Non-Performing Loan (NPL %)** ranking (`BR06 Can Tho` highest at **9.35%** vs. `BR04 Hanoi Cau Giay` lowest at **3.68%**).
2. **CASA Ratio (%)** and **Loan-to-Deposit Ratio (LDR %)** liquidity monitoring.
3. Monthly Net Interest & Fee Operating Income **MoM Growth (%)** via `LAG()`.
4. **SBV 5-Group Credit Risk Matrix** (86.48% Group 1 Standard, 7.04% Group 2 Special Mention, 6.49% Groups 3–4 NPL).

## Quick Start (Zero External Dependencies — Python 3.12+)
```bash
python src/etl_pipeline.py
python -m unittest discover -s tests -v
```

## Related Banking & AI Projects (`@nguyenisnotwibu`)
* [bank-risk-analytics](https://github.com/nguyenisnotwibu/bank-risk-analytics) — DuckDB Star-Schema & loan risk analysis on 1.08M Czech bank transactions
* [bank-marketing-sql](https://github.com/nguyenisnotwibu/bank-marketing-sql) — SQL campaign conversion analytics across 41,188 customers
* [credit-risk-woe-scorecard](https://github.com/nguyenisnotwibu/credit-risk-woe-scorecard) — WoE/IV Credit Scorecard (300–850 PDO=50) & Boosted Ensemble
* [digital-banking-casa-ba-funnel](https://github.com/nguyenisnotwibu/digital-banking-casa-ba-funnel) — Digital Banking eKYC Funnel, CASA Churn Engine & Agile BRD
