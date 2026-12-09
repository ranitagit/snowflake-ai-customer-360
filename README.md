# snowflake-ai-customer-360

# AI-Enriched Customer 360 Data Warehouse (Snowflake + Gemini + Pydantic)

An end-to-end **Medallion Data Warehouse** and **Governed LLM Enrichment Pipeline** built on real Brazilian e-commerce data (Olist dataset). It combines deterministic SQL aggregations in **Snowflake** with schema-enforced unstructured text classification using **Google Gemini** (`gemini-3.5-flash-lite`) and **Pydantic**.

---

## 1. Business Problem & Engineering Approach

E-commerce teams track orders, spend, and delivery delays in structured tables, while critical churn signals (late deliveries, damaged items, billing disputes) remain trapped in multilingual, unstructured customer reviews.

* **Deterministic SQL for Metrics:** Customer deduplication, order totals, lifetime value (LTV), and delivery delay math run strictly in SQL (`SILVER` & `GOLD`) so financial figures remain 100% reproducible.
* **Governed LLM for Unstructured Text:** An external Python enrichment pipeline reads written reviews from Snowflake `SILVER`, enforces a strict Pydantic JSON schema, translates/summarizes Portuguese reviews into English, and writes validated insights back to Snowflake.

---

## 2. Architecture

```text
+-------------------------------------------------------------------------+
|                        BRONZE LAYER (Snowflake)                         |
|  RAW_CUSTOMERS | RAW_ORDERS | RAW_ORDER_ITEMS | RAW_ORDER_PAYMENTS |    |
|  RAW_ORDER_REVIEWS (Olist Public E-Commerce Dataset)                    |
+------------------------------------+------------------------------------+
                                     |
                                     v
+-------------------------------------------------------------------------+
|                        SILVER LAYER (Snowflake)                         |
|  - STG_CUSTOMERS (deduplicated at CUSTOMER_UNIQUE_ID grain)             |
|  - STG_ORDERS_ENRICHED (payment totals + delivery delay calculations)   |
|  - STG_REVIEWS_WITH_TEXT (filtered non-empty reviews + SHA-256 hash)    |
+--------------------+-----------------------------------+----------------+
                     |                                   ^
                     v                                   |
+------------------------------------+  +---------------------------------+
|   LLM ENRICHMENT (Python/Colab)    |  |   SILVER.AI_REVIEW_INSIGHTS     |
|  - Gemini (gemini-3.5-flash-lite)  |  |  - SENTIMENT_LABEL              |
|  - Pydantic schema validation      |->|  - ISSUE_CATEGORY               |
|  - Rate-limit pacing & quarantine  |  |  - ENGLISH_SUMMARY              |
+------------------------------------+  |  - MODEL_NAME & PROMPT_VERSION  |
                                        +----------------+----------------+
                                                         |
                                                         v
+-------------------------------------------------------------------------+
|                         GOLD LAYER (Snowflake)                          |
|  GOLD.DIM_CUSTOMER_360                                                  |
|  Unified customer profile combining LTV, order counts, delivery delays, |
|  AI-extracted issue categories, English summaries & churn risk segment. |
+-------------------------------------------------------------------------+
