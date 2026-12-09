import os
import time
from datetime import datetime, timezone
from typing import Literal

import pandas as pd
import snowflake.connector
from google import genai
from google.genai import types
from pydantic import BaseModel, Field, ValidationError
from snowflake.connector.pandas_tools import write_pandas

SNOWFLAKE_CONFIG = {
    "account": os.environ["SNOWFLAKE_ACCOUNT"],
    "user": os.environ["SNOWFLAKE_USER"],
    "password": os.environ["SNOWFLAKE_PASSWORD"],
    "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    "database": os.getenv("SNOWFLAKE_DATABASE", "CUSTOMER_360_DB"),
    "schema": os.getenv("SNOWFLAKE_SCHEMA", "SILVER"),
}
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"]
PREFERRED_MODELS = ["gemini-3.5-flash-lite", "gemini-4-hydrogen", "gemini-3.8-flash"]
PROMPT_VERSION = "v1.3_pydantic_olist_classifier"
BATCH_LIMIT = 50
SLEEP_SECONDS = 4.2


class ReviewExtraction(BaseModel):
    sentiment_label: Literal["positive", "neutral", "negative"]
    issue_category: Literal[
        "late_delivery",
        "wrong_or_damaged_item",
        "poor_product_quality",
        "billing_or_refund",
        "positive_praise",
        "other",
    ]
    english_summary: str = Field(max_length=140)


def select_model(client: genai.Client) -> str:
    available = [m.name.replace("models/", "") for m in client.models.list()]
    for candidate in PREFERRED_MODELS:
        if candidate in available:
            return candidate
    return next((m for m in available if "gemini" in m and "flash" in m), PREFERRED_MODELS[0])


def run_enrichment() -> None:
    client = genai.Client(api_key=GEMINI_API_KEY)
    chosen_model = select_model(client)
    print(f"Using Gemini model: {chosen_model}")

    conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    query = f"""
    SELECT
        REVIEW_ID,
        ORDER_ID,
        CUSTOMER_UNIQUE_ID,
        REVIEW_SCORE,
        REVIEW_TEXT,
        CONTENT_HASH
    FROM CUSTOMER_360_DB.SILVER.STG_REVIEWS_WITH_TEXT
    ORDER BY REVIEW_CREATED_TS DESC
    LIMIT {BATCH_LIMIT}
    """
    df_reviews = pd.read_sql(query, conn)
    print(f"Fetched {len(df_reviews)} real customer reviews from Snowflake.")

    enriched_rows = []
    latencies = []

    for _, row in df_reviews.iterrows():
        t0 = time.perf_counter()
        prompt = (
            "Analyze this Brazilian e-commerce customer review (may be in Portuguese or English). "
            "Classify its sentiment, pick the single best issue_category, and write a concise English summary (under 15 words).\n\n"
            f"Star Rating: {row['REVIEW_SCORE']}/5\n"
            f"Review Text: {row['REVIEW_TEXT']}"
        )
        try:
            resp = client.models.generate_content(
                model=chosen_model,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=ReviewExtraction,
                    temperature=0.0,
                ),
            )
            parsed = ReviewExtraction.model_validate_json(resp.text)
            sentiment = parsed.sentiment_label
            category = parsed.issue_category
            summary = parsed.english_summary.strip()
            is_valid = True
        except (ValidationError, Exception) as err:
            sentiment = "unknown"
            category = "quarantine_failed"
            summary = f"Quarantined: {str(err)[:80]}"
            is_valid = False

        latencies.append(time.perf_counter() - t0)
        enriched_rows.append(
            {
                "REVIEW_ID": row["REVIEW_ID"],
                "ORDER_ID": row["ORDER_ID"],
                "CUSTOMER_UNIQUE_ID": row["CUSTOMER_UNIQUE_ID"],
                "REVIEW_SCORE": int(row["REVIEW_SCORE"]),
                "REVIEW_TEXT": row["REVIEW_TEXT"],
                "CONTENT_HASH": row["CONTENT_HASH"],
                "SENTIMENT_LABEL": sentiment,
                "ISSUE_CATEGORY": category,
                "ENGLISH_SUMMARY": summary,
                "IS_VALID_AI_OUTPUT": is_valid,
                "MODEL_NAME": chosen_model,
                "PROMPT_VERSION": PROMPT_VERSION,
                "PROCESSED_AT": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
        time.sleep(SLEEP_SECONDS)

    df_enriched = pd.DataFrame(enriched_rows)
    avg_latency = sum(latencies) / len(latencies)
    valid_rate = df_enriched["IS_VALID_AI_OUTPUT"].mean() * 100
    print(f"Enriched {len(df_enriched)} rows | Avg latency: {avg_latency:.2f}s | Valid rate: {valid_rate:.1f}%")

    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE CUSTOMER_360_DB.SILVER.AI_REVIEW_INSIGHTS;")
    _, _, nrows, _ = write_pandas(
        conn,
        df_enriched,
        table_name="AI_REVIEW_INSIGHTS",
        database="CUSTOMER_360_DB",
        schema="SILVER",
    )
    print(f"Loaded {nrows} rows back into Snowflake SILVER.AI_REVIEW_INSIGHTS!")
    cur.close()
    conn.close()


if __name__ == "__main__":
    run_enrichment()
