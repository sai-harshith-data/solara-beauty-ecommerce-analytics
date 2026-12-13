# Solara Beauty — Ecommerce Analytics Platform

An end-to-end data engineering and business intelligence portfolio project for a fictional beauty ecommerce business. The platform demonstrates how fragmented commerce, customer, marketing, website, inventory and returns data can be transformed into a central analytics model and a six-page executive dashboard.

**Tools:** Python · Jupyter · Azure Data Lake Storage Gen2 · Databricks · PySpark · Delta Lake · Unity Catalog · SQL · Power BI · DAX

> **Project disclaimer:** Solara Beauty is fictional. All business records are synthetic. No private Bali Body data, live ecommerce API integrations or actual company performance figures are used.

## Business problem

Ecommerce businesses may collect orders, customer records, campaign performance and inventory information in separate systems. This can make it difficult to reconcile metrics, understand commercial performance and identify operational risks. This project demonstrates an approach to centralising those datasets and providing reusable business intelligence.

## System architecture

```mermaid
flowchart LR
    A[Python / Jupyter<br/>Synthetic data generation] --> B[8 CSV datasets]
    B -. Separate demo upload .-> C[Azure ADLS Gen2<br/>Demonstration landing zone]
    B --> D[Databricks managed Volume<br/>bronze.raw_files]
    subgraph L[Databricks lakehouse / Unity Catalog]
      E[Bronze<br/>Raw data and metadata] --> F[Silver<br/>Clean and validate]
      F --> G[Gold<br/>Dimensions and facts]
      H[Bronze incremental] --> I[Silver incremental] --> J[Gold incremental]
      G --> K[Full-refresh quality checks]
      J --> M[Incremental quality checks]
    end
    D --> E
    D --> H
    J --> N[Databricks SQL Warehouse]
    N --> O[Power BI DirectQuery<br/>Semantic model and DAX]
    O --> P[Six-page business dashboard]
```

Azure storage was configured as a demonstration landing zone. In the implemented Databricks Free Edition workflow, the same CSV files were uploaded separately to a managed Volume, which is the actual pipeline input. The diagram deliberately does not imply a live Azure-to-Databricks ingestion connection.

## Source datasets

| Dataset | Grain / purpose |
|---|---|
| `customers.csv` | One customer; demographic and acquisition attributes |
| `products.csv` | One product; category, price and cost |
| `orders.csv` | One order; channel, date and order totals |
| `order_items.csv` | One product line within an order |
| `inventory_snapshot.csv` | One product, warehouse and snapshot date |
| `marketing_campaigns.csv` | One campaign, country and date |
| `web_sessions.csv` | One website session and funnel activity |
| `returns.csv` | One return record associated with an order line |

The synthetic dataset includes 1,000 customer records and 50,000 website sessions. Orders and order items are separated to support multiple products in an order without repeating groups.

## Data engineering

| Layer | Responsibility |
|---|---|
| Bronze | CSV ingestion, source preservation and ingestion metadata |
| Silver | Type casting, standardisation, deduplication, business-rule validation and referential integrity |
| Gold | Analytics-ready fact tables, dimensions, surrogate keys and business calculations |

Two separate Databricks Jobs implement the ELT workflow:

| Full refresh | MERGE-based loading |
|---|---|
| `bronze_ingestion` | `bronze_incremental` |
| `silver_transformations` | `silver_incremental` |
| `gold_model` | `gold_incremental` |
| `data_quality_checks` | `data_quality_incremental` |

- Full refresh rebuilds target tables using overwrite.
- MERGE-based loading upserts records using business keys and preserves existing dimension surrogate keys.
- Both workflows were manually executed successfully twice during development. Unchanged-input reruns demonstrated stable row counts for the MERGE-based pipeline.
- Data-quality notebooks check key uniqueness, null keys, referential integrity, business rules and selected Silver-to-Gold reconciliations. Failed checks are designed to fail the job.

The current MERGE implementation reads complete CSV snapshots; it is not source-side change data capture (CDC). A separate incremental-loading demonstration explores deduplication and watermarks.

## Dimensional model

The Gold model contains three shared dimensions and five fact tables. The dimensions filter facts through one-to-many relationships in the Power BI semantic model.

| Fact table | Grain | Related dimensions |
|---|---|---|
| `fact_sales` | Order item | Date, customer, product |
| `fact_marketing` | Campaign, country, date | Date |
| `fact_web_sessions` | Website session | Date, customer |
| `fact_inventory` | Product, warehouse, snapshot date | Date, product |
| `fact_returns` | Return record | Date, customer, product |

```mermaid
erDiagram
    dim_date ||--o{ fact_sales : date_key
    dim_date ||--o{ fact_marketing : date_key
    dim_date ||--o{ fact_web_sessions : date_key
    dim_date ||--o{ fact_inventory : date_key
    dim_date ||--o{ fact_returns : date_key
    dim_customer o|--o{ fact_web_sessions : customer_key
    dim_customer ||--o{ fact_sales : customer_key
    dim_customer ||--o{ fact_returns : customer_key
    dim_product ||--o{ fact_sales : product_key
    dim_product ||--o{ fact_inventory : product_key
    dim_product ||--o{ fact_returns : product_key
```

The optional customer association on website sessions accommodates anonymous visitors. Facts are not directly joined to one another in the semantic model.

## Power BI dashboard

The report connects to the incremental Gold tables through a Databricks SQL Warehouse using DirectQuery. It includes six business-facing pages:

| Page | Analytical focus |
|---|---|
| Executive Overview | Revenue, orders, units, gross profit, gross margin and AOV |
| Sales & Product Performance | Top products, category profitability and sales channels |
| Customer Analytics | Acquisition channels, age groups and customer geography |
| Marketing Performance | Spend, attributed revenue, ROAS and conversion rates |
| Website Funnel | Session activity, conversion and stage-level progression |
| Inventory & Returns | Latest stock snapshot, reorder gaps, return reasons and return rates |

**[View the Power BI report files and PDF](powerbi/)** · **[Dashboard screenshots](powerbi/screenshots/)**

The exported PDF provides an offline view without a live Databricks connection. The PBIX may require access to an appropriate semantic model or data source to refresh or interact with live data.

### Illustrative dashboard results

| Metric | Synthetic result |
|---|---:|
| Completed-order net sales | $330.50K |
| Completed orders | 3,668 |
| Units sold | 10,066 |
| Average order value | $90.10 |
| Gross profit | $208.14K |
| Gross margin | 62.98% |
| Website sessions | 50,000 |
| Website conversion rate | 7.57% |

These figures describe the simulated dataset, not a real company's performance.

## Repository structure

```text
solara-beauty-ecommerce-analytics/
├── data/              # Synthetic CSV datasets
├── data_generation/   # Data generation notebooks
├── databricks/        # ELT, quality checks, and business analysis notebooks
├── powerbi/           # PBIX, PDF and dashboard screenshots
├── architecture/      # Technical diagrams
├── docs/              # Supporting documentation
├── .gitignore
└── README.md
```

## Reproduction guide

1. Review or run the data generation notebooks in `data_generation/`.
2. Create a Databricks catalog or use the available workspace catalog; configure the Bronze managed Volume and upload the eight CSV files in `data/`.
3. Adjust catalog names and file paths in the notebooks to match your own environment.
4. Import the Databricks source notebooks. Run the full-refresh path or initialise and run the MERGE-based path in Bronze → Silver → Gold → data-quality order.
5. Configure a SQL Warehouse and a Power BI connection using your own credentials. Build or reconnect the semantic model to the eight Gold tables.
6. Use the PDF and screenshots to review the dashboard without a live connection.

The notebooks are designed for a Databricks environment; they are not a standalone local Python application. Cloud resources, workspace configuration and credentials must be supplied separately.

## Limitations and future improvements

- **Synthetic data:** independent generation of marketing and transactional records means attributed marketing revenue and actual sales revenue are not reconciled. Some simulated email campaigns have unusually high ROAS. These are not real commercial findings.
- **Currency:** a production implementation should verify transaction currency and apply consistent exchange-rate conversion before aggregating across markets.
- **Ingestion:** live Shopify, Amazon and marketing platform APIs or connectors are not implemented. A production version would add managed ingestion, change tracking and retry mechanisms.
- **Incremental processing:** the current pipeline scans full snapshots and uses Delta MERGE for upserts. Source-side watermarks or CDC would enable truly change-only extraction.
- **Deployment:** jobs were manually triggered, not established as a production schedule. Additional monitoring, alerting, access controls and operational testing would be required for a production deployment.
- **Validation:** development-time job and data-quality checks were completed; a separate final end-to-end validation run was not performed before repository packaging.

## Author

**Sai Harshith Reddy Moddu** — Master of Data Science, Monash University.

This independent portfolio project demonstrates data engineering, dimensional modelling, SQL analytics and business intelligence skills.
