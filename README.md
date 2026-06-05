# Colombia Exports Pipeline

A data engineering project for analyzing Colombian export data published monthly by DIAN. Implements a local Medallion Architecture (Bronze → Silver → Gold) using Parquet files, with a Jupyter notebook for analytical queries and visualizations.

Built as a prototype for a consulting client interested in understanding Colombia's export behavior across companies, destinations, and product categories.

**Data source:** [DIAN — Bases Estadísticas de Comercio Exterior](https://www.dian.gov.co/dian/cifras/Paginas/Bases-Estadisticas-de-Comercio-Exterior-Importaciones-y-Exportaciones.aspx)

---

## Project Structure

```
colombia-exports-pipeline/
├── etl_pipeline.py          # Bronze → Silver → Gold ETL
├── analisis.ipynb           # Analytical notebook (client questions + extra analyses)
├── datos_dian/              # Raw DIAN Excel files (not committed)
│   ├── 07_Exportaciones_2025_Julio.xlsx
│   ├── 08_Exportaciones_2025_Agosto.xlsx
│   └── 09_Exportaciones_2025_Septiembre.xlsx
├── data_lake/
│   ├── bronze/              # Raw ingested Parquet files
│   ├── silver/              # Cleaned and validated Parquet files
│   ├── gold/                # Aggregated analytical tables
│   └── pipeline_metadata.json
├── reports/
│   └── figures/             # Exported chart images
└── .gitignore
```

---

## Architecture

### Local Prototype — Medallion Architecture

```
DIAN Portal (xlsx/csv)
        │
        ▼
┌───────────────────────────────────────────────┐
│                BRONZE LAYER                   │
│  Raw data as-is + ingestion metadata          │
│  _ingestion_date, _source_file                │
│  Format: Parquet (one file per month)         │
└──────────────────┬────────────────────────────┘
                   │
                   ▼
┌───────────────────────────────────────────────┐
│                SILVER LAYER                   │
│  • Column names normalized (upper, stripped)  │
│  • Numeric columns cast (FOB, weight, units)  │
│  • Null / zero FOB records removed            │
│  • Dates parsed (YYYYMMDD → datetime)         │
│  • Text fields trimmed and uppercased         │
│  • Unique export ID generated                 │
│  • Quality score + processed timestamp added  │
│  Format: Parquet, partitioned by month        │
└──────────────────┬────────────────────────────┘
                   │
                   ▼
┌───────────────────────────────────────────────┐
│                 GOLD LAYER                    │
│  5 aggregated analytical tables (Parquet):    │
│  • top_exportadores_mensual                   │
│  • valor_fob_mensual                          │
│  • destinos_principales_6m                    │
│  • productos_top                              │
│  • regiones_origen                            │
└───────────────────────────────────────────────┘
```

---

## ETL Pipeline (`etl_pipeline.py`)

### Bronze — Raw Ingestion

Reads DIAN Excel or CSV files and saves them as Parquet with provenance metadata. Supports `.csv` and `.xlsx`/`.xls`.

### Silver — Cleaning & Validation

| Transformation | Detail |
|---------------|--------|
| Column normalization | Strip whitespace, convert to uppercase |
| Numeric casting | `VALOR_FOB_USD`, `PESO_NETO_KGS`, `CANTIDAD_UNIDADES_FISICAS`, etc. |
| Quality filter | Drop rows where `VALOR_FOB_USD` is null or ≤ 0 |
| Date parsing | `FECHA_DECLARACION_EXPORTACION`: `YYYYMMDD` → datetime |
| Text cleaning | Trim and uppercase: exporter name, destination country, region, export mode |
| ID generation | `ID_EXPORTACION` = `FECHA_PROCESO_NUMERO_SERIE_NIT` |

### Gold — Aggregations

| Table | Grain | Key Metrics |
|-------|-------|-------------|
| `top_exportadores_mensual` | Month × Exporter | Total FOB USD, weight, export count |
| `valor_fob_mensual` | Month | Total FOB USD, total FOB COP, export count, weight |
| `destinos_principales_6m` | Country | FOB USD, weight, export count, unique exporters |
| `productos_top` | Subpartida (HS code) | FOB USD, weight, export count, unique exporters |
| `regiones_origen` | Colombian region | FOB USD, weight, export count, unique exporters |

### Running the Pipeline

```bash
python etl_pipeline.py
```

The `csv_files` dictionary in `__main__` maps month keys to file paths. Adjust as needed:

```python
csv_files = {
    '202507': './datos_dian/07_Exportaciones_2025_Julio.xlsx',
    '202508': './datos_dian/08_Exportaciones_2025_Agosto.xlsx',
    '202509': './datos_dian/09_Exportaciones_2025_Septiembre.xlsx'
}
```

---

## Analytical Notebook (`analisis.ipynb`)

Reads from the Gold layer and answers the client's questions plus two additional analyses.

### Client Questions

**1. Which companies exported the most in the last month?**

Top 10 exporters by FOB value for the latest available month, with market concentration metric.

Sample output (September 2025):

| # | Company | FOB USD | Exports |
|---|---------|---------|---------|
| 1 | ECOPETROL S.A. | $707,729,327 | 58 |
| 2 | CONTINENTAL GOLD LIMITED | $326,729,122 | 16 |
| 3 | DRUMMOND LTD | $230,842,287 | 290 |

> Top 10 accounts for **38.64%** of total exports in September 2025.

**2. What is the total FOB value of exports month by month?**

Monthly time series from `valor_fob_mensual`, showing total USD, total COP, and export count per month.

**3. Which destinations received the most exports in the last 6 months?**

Top destinations from `destinos_principales_6m`, ranked by total FOB USD, with number of unique exporters per country.

### Additional Analyses

**4. Export concentration by product (HS subpartida)**

Identifies which product categories drive the most export value, using `productos_top`. Highlights dependency on specific commodities (oil, coal, gold).

**5. Regional origin analysis**

Breaks down exports by Colombian region of origin using `regiones_origen`, showing which departments contribute most to national export value and volume.

---

## Cloud Architecture Proposal

For monthly automated updates, the recommended production architecture on AWS:

```
DIAN Portal (manual download or scrape)
        │
        ▼
    AWS S3 (raw zone)
        │
        ▼
  AWS Glue / Lambda
  (triggered on S3 upload)
        │
   ┌────┴────┐
   ▼         ▼
 S3 silver  S3 gold
 (cleaned)  (aggregated)
        │
        ▼
  AWS Athena or Redshift Serverless
  (SQL access for dashboards)
        │
        ▼
  Amazon QuickSight / Streamlit
  (client dashboard)
```

**Orchestration:** AWS EventBridge (monthly trigger) → Lambda or Glue job  
**Storage:** S3 with Parquet + partitioning by year/month  
**Compute:** AWS Glue (serverless Spark) for heavy transforms  
**Query layer:** Athena (pay-per-query) or Redshift Serverless  
**Cost driver:** Glue DPU hours and Athena scan volume — keep Parquet compressed and well-partitioned to minimize both

---

## Setup

### Requirements

```bash
pip install pandas numpy matplotlib seaborn pyarrow openpyxl pathlib
```

### Run

```bash
# 1. Place DIAN Excel files in ./datos_dian/
# 2. Run the ETL pipeline
python etl_pipeline.py

# 3. Open the analysis notebook
jupyter notebook analisis.ipynb
```

---

## Notes

- DIAN files are **not committed** to the repository due to size. Download them from the [DIAN portal](https://www.dian.gov.co/dian/cifras/Paginas/Bases-Estadisticas-de-Comercio-Exterior-Importaciones-y-Exportaciones.aspx) and place them in `./datos_dian/`.
- The pipeline is designed for 2–3 months of data as a prototype. It scales horizontally — add more months to `csv_files` and re-run.
- Pipeline execution metadata is saved to `data_lake/pipeline_metadata.json` after each run for traceability.
