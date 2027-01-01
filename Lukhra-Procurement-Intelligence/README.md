# Lukhra Procurement Intelligence — V2

End-to-end procurement analytics and data engineering portfolio by Krishan Kumar Lukhra.

**SQL Server · Python · Parquet · Databricks · PySpark · Delta Lake · Power BI**

## Actual Databricks execution

On 1 January 2027, all five V2 tasks succeeded in the Databricks job graph (8m 2s).

```mermaid
flowchart LR
  A[SQL Server] --> B[Python / Parquet snapshot]
  B --> C[Environment setup]
  C --> D[Bronze]
  D --> E[Silver]
  E --> F[Gold]
  F --> G[Data quality gate]
```

V2 consumes a staged immutable Parquet snapshot. Candidate schemas are isolated from previous runs; no production promotion is automatic. SQL extraction and the Power BI model were tested separately.

## Validated development baseline (V1)

| Metric | Result |
|---|---:|
| Source tables | 23 |
| Reconciled source rows | 1,101,095 |
| Sales transactions | 50,000 |
| Gold analytics tables | 9 |
| Data quality checks | 260/260 passed |
| Total demo spend | £53,952,341.45 |
| Potential opportunity | £677,897.28 |

All figures are synthetic demo data; the opportunity is not realised savings. The 260-rule result is V1, not the V2 audit count.

## Source and demo files

The project source archive contains the original available SQL, Python, Databricks V1/V2 notebooks, editable native Power BI PBIP project, DAX, report definitions, documentation, tests, and assistant code. The generated example data is separated into downloadable archives. Extract the source archive first, then extract each foundation data archive into the foundation directory; copy the reporting CSV files into powerbi-native/data/bi for the native report. See the guides inside the source archive.

The original legacy PBIX in the parent repository is preserved. The final local PBIX, separately executed Windows extraction scripts and live Databricks catalog contents were not available as files for this publication.

[LinkedIn demonstration](https://www.linkedin.com/feed/update/urn:li:activity:7544618347909267456/)
