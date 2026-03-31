"""
dags/library_etl_dag.py

Library ETL — Apache Airflow 3 (TaskFlow API).
DS1 and DS3 are read directly from data/bronze/ (no copying).
DS2 is produced by scraping and saved to data/bronze/.

Task graph
──────────
extract_ds1 ──► transform_ds1 ──┬──► transform_ds2 ──┐
scrape_ds2  ──────────────────►─┘                    ├──► combine_and_load
extract_ds3 ──► transform_ds3 ──────────────────────►─┘
"""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from pipeline import (
    combine_and_load as _combine_and_load,
    extract_ds1      as _extract_ds1,
    extract_ds3      as _extract_ds3,
    scrape_ds2       as _scrape_ds2,
    transform_ds1    as _transform_ds1,
    transform_ds2    as _transform_ds2,
    transform_ds3    as _transform_ds3,
)


@dag(
    dag_id="library_etl",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["etl", "library"],
    doc_md=__doc__,
)
def library_etl():

    # ── EXTRACT ───────────────────────────────────────────────────────────────

    @task(task_id="extract_ds1")
    def extract_ds1():
        """Read library.db from disk — books, authors, categories."""
        _extract_ds1()

    @task(task_id="scrape_ds2", retries=3, retry_delay=timedelta(seconds=30))
    def scrape_ds2():
        """Scrape books.toscrape.com → data/bronze/books_to_scrape.json"""
        _scrape_ds2(pages=50)

    @task(task_id="extract_ds3")
    def extract_ds3():
        """Read books.csv + ratings.csv from disk."""
        _extract_ds3()

    # ── TRANSFORM ────────────────────────────────────────────────────────────

    @task(task_id="transform_ds1")
    def transform_ds1():
        """Decode IDs → names, normalise dates → bronze/transformed/ds1_lookup.csv"""
        _transform_ds1()

    @task(task_id="transform_ds2")
    def transform_ds2():
        """Clean scraped fields, left-join DS1 on title → bronze/transformed/ds2_clean.csv"""
        _transform_ds2()

    @task(task_id="transform_ds3")
    def transform_ds3():
        """Aggregate ratings, enrich from DS1 → bronze/transformed/ds3_clean.csv"""
        _transform_ds3()

    # ── LOAD ─────────────────────────────────────────────────────────────────

    @task(task_id="combine_and_load")
    def combine_and_load() -> int:
        """ds2_clean + ds3_clean → data/silver/library_cleaned.csv"""
        n = _combine_and_load()
        print(f"✓ {n:,} books written to silver/library_cleaned.csv")
        return n

    # ── WIRE ─────────────────────────────────────────────────────────────────

    t_extract_ds1   = extract_ds1()
    t_scrape_ds2    = scrape_ds2()
    t_extract_ds3   = extract_ds3()

    t_transform_ds1 = transform_ds1()
    t_transform_ds2 = transform_ds2()
    t_transform_ds3 = transform_ds3()
    t_load          = combine_and_load()

    t_extract_ds1 >> t_transform_ds1
    t_transform_ds1 >> [t_transform_ds2, t_transform_ds3]
    t_scrape_ds2    >> t_transform_ds2
    t_extract_ds3   >> t_transform_ds3
    [t_transform_ds2, t_transform_ds3] >> t_load


library_etl()
