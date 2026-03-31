"""
etl/pipeline.py
Pure ETL logic — no Airflow imports.

Data layout
───────────
data/bronze/
  library.db                  ← DS1, already on disk, read directly
  books.csv                   ← DS3, already on disk, read directly
  ratings.csv                 ← DS3, already on disk, read directly
  books_to_scrape.json        ← DS2, written here by scrape_ds2
  transformed/
    ds1_lookup.csv
    ds2_clean.csv
    ds3_clean.csv
data/silver/
  library_cleaned.csv
"""

import ast
import json
import os
import sqlite3
import time

import pandas as pd
import requests
from bs4 import BeautifulSoup, Tag
from pydantic import BaseModel

_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/123.0.0.0 Safari/537.36"
    )
}


def _get(url: str, retries: int = 5, backoff: float = 3.0) -> str:
    """GET with retries, exponential backoff and a browser User-Agent."""
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, headers=_HEADERS, timeout=15)
            resp.raise_for_status()
            return resp.text
        except (requests.RequestException, ConnectionResetError) as exc:
            if attempt == retries:
                raise
            wait = backoff ** attempt          # exponential: 3, 9, 27, 81s
            print(f"  ↺ attempt {attempt}/{retries} failed ({exc}), retrying in {wait:.0f}s…")
            time.sleep(wait)

DATA_ROOT = os.environ.get("DATA_ROOT", "/opt/airflow/data")


# ──────────────────────────────────────────────────────────────
# HELPERS
# ──────────────────────────────────────────────────────────────

def _p(key: str) -> str:
    """Resolve a relative key to an absolute path under DATA_ROOT."""
    return os.path.join(DATA_ROOT, key)


def _ensure_dir(key: str) -> None:
    os.makedirs(os.path.dirname(_p(key)), exist_ok=True)


def _decode_ids(series: pd.Series, lookup: dict) -> pd.Series:
    def _decode(val):
        if pd.isna(val):
            return ""
        ids = ast.literal_eval(val) if isinstance(val, str) else val
        return ", ".join(str(lookup.get(i, i)) for i in ids)
    return series.apply(_decode)


def _normalise_year(series: pd.Series) -> pd.Series:
    return (
        pd.to_numeric(series, errors="coerce")
        .replace(0, pd.NA)
        .astype("Int64")
        .astype(str)
        .replace("<NA>", pd.NA)
    )



# ──────────────────────────────────────────────────────────────
# EXTRACT — read raw sources from disk (no copying, no transformation)
# ──────────────────────────────────────────────────────────────

def extract_ds1() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Read books, authors and categories tables from library.db."""
    conn = sqlite3.connect(_p("bronze/library.db"))
    books = pd.read_sql(
        """SELECT isbn10, title, authors, description, categories,
                  publication_date, rating_avg, rating_count
           FROM books""",
        conn,
    )
    authors    = pd.read_sql("SELECT * FROM authors",    conn)
    categories = pd.read_sql("SELECT * FROM categories", conn)
    conn.close()
    print(f"✓ DS1 extracted: {len(books):,} books, {len(authors):,} authors, {len(categories):,} categories")
    return books, authors, categories


def extract_ds3() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read books.csv and ratings.csv from disk."""
    books = pd.read_csv(
        _p("bronze/books.csv"),
        usecols=["ISBN", "Book-Title", "Book-Author", "Year-Of-Publication"],
        low_memory=False,
    ).rename(columns={
        "ISBN": "isbn10",
        "Book-Title": "title",
        "Book-Author": "authors",
        "Year-Of-Publication": "publication_date",
    })
    ratings = pd.read_csv(
        _p("bronze/ratings.csv"),
        sep=";",
        usecols=["ISBN", "Book-Rating"],
    ).rename(columns={"ISBN": "isbn10", "Book-Rating": "rating"})
    print(f"✓ DS3 extracted: {len(books):,} books, {len(ratings):,} ratings")
    return books, ratings


# ──────────────────────────────────────────────────────────────
# SCRAPE — only DS2 needs to be produced; DS1 and DS3 are already on disk
# ──────────────────────────────────────────────────────────────

_BASE_CATALOGUE = "https://books.toscrape.com/catalogue/"
_BASE           = "https://books.toscrape.com/"


class _Book(BaseModel):
    title:       str
    price:       str
    note:        str
    in_stock:    str
    img_url:     str
    description: str
    category:    str


def _scrape_article(article: Tag) -> _Book:
    lien = article.find("a").get("href").split("../")[-1]
    doc  = _get(_BASE_CATALOGUE + lien)
    soup = BeautifulSoup(doc, "html.parser")

    header      = soup.find("div", {"class": "product_main"})
    title       = header.find("h1").text.strip()
    price       = header.find("p", {"class": "price_color"}).text
    note        = header.find("p", {"class": "star-rating"}).get("class")[-1]
    dispo       = header.find("p", {"class": "availability"}).text.strip()
    img_url     = soup.find("img")["src"].replace("../../", _BASE)
    desc_div    = soup.find("div", {"id": "product_description"})
    description = (
        desc_div.find_next_sibling("p").text.encode("latin-1").decode("utf-8")
        if desc_div else ""
    )
    category = soup.find("ul", {"class": "breadcrumb"}).findAll("a")[2].text

    return _Book(
        title=title, price=price, note=note,
        in_stock=dispo, img_url=img_url,
        description=description, category=category,
    )


def scrape_ds2(pages: int = 50) -> None:
    """Scrape books.toscrape.com → data/bronze/books_to_scrape.json."""
    books: list[dict] = []

    for page_num in range(1, pages + 1):
        url      = _BASE_CATALOGUE + f"page-{page_num}.html"
        html_doc = _get(url)
        soup     = BeautifulSoup(html_doc, "html.parser")
        articles = soup.find_all("article", {"class": "product_pod"})

        for article in articles:
            books.append(_scrape_article(article).model_dump())
            time.sleep(0.3)   # polite delay between articles

        print(f"Page {page_num}/{pages} scraped — {len(articles)} books")
        time.sleep(1.0)   # polite delay between pages

    dest = "bronze/books_to_scrape.json"
    _ensure_dir(dest)
    with open(_p(dest), "w", encoding="utf-8") as f:
        json.dump(books, f, indent=2, ensure_ascii=False)
    print(f"✓ saved {len(books)} books → {_p(dest)}")


# ──────────────────────────────────────────────────────────────
# TRANSFORM — read directly from data/bronze/, write to bronze/transformed/
# ──────────────────────────────────────────────────────────────

def transform_ds1() -> None:
    """
    Extract DS1 then decode ID lists → names, normalise dates.
    Write lookup CSV to bronze/transformed/.
    """
    books, authors, categories = extract_ds1()

    authors_dict    = authors.set_index("author_id")["author_name"].to_dict()
    categories_dict = categories.set_index("category_id")["category_name"].to_dict()

    books["authors"]          = _decode_ids(books["authors"],    authors_dict)
    books["categories"]       = _decode_ids(books["categories"], categories_dict)
    books["publication_date"] = _normalise_year(books["publication_date"])
    books = books.drop_duplicates(subset="title", keep="first")

    dest = "bronze/transformed/ds1_lookup.csv"
    _ensure_dir(dest)
    books.to_csv(_p(dest), index=False)
    print(f"✓ ds1_lookup → {_p(dest)}")


def transform_ds2() -> None:
    """
    Read scraped JSON from disk + DS1 lookup CSV.
    Clean fields, left-join DS1 on exact title.
    Write to bronze/transformed/.
    """
    NOTES = {"One": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5}

    ds2    = pd.read_json(_p("bronze/books_to_scrape.json"))
    lookup = pd.read_csv(_p("bronze/transformed/ds1_lookup.csv"))

    ds2["price"]    = ds2["price"].str.replace("Â£", "", regex=False).str.strip().astype(float)
    ds2["note"]     = ds2["note"].map(NOTES)
    ds2["in_stock"] = ds2["in_stock"].str.strip().str.contains("In stock")
    ds2 = ds2.drop_duplicates(subset="title", keep="first")

    ds2 = ds2.merge(
        lookup[[
            "title", "isbn10", "authors", "description",
            "categories", "publication_date", "rating_avg", "rating_count",
        ]],
        on="title",
        how="left",
    )
    ds2["category"] = ds2["category"].combine_first(ds2["categories"])
    ds2 = ds2.drop(columns=["categories"])

    dest = "bronze/transformed/ds2_clean.csv"
    ds2.to_csv(_p(dest), index=False)
    print(f"✓ ds2_clean → {_p(dest)}")


def transform_ds3() -> None:
    """
    Extract DS3 then aggregate ratings, enrich with DS1 description + category.
    Write to bronze/transformed/.
    """
    books, ratings = extract_ds3()
    lookup = pd.read_csv(_p("bronze/transformed/ds1_lookup.csv"))

    ratings_agg = (
        ratings
        .groupby("isbn10")
        .agg(rating_avg=("rating", "mean"), rating_count=("rating", "count"))
        .reset_index()
    )

    ds3 = (
        books
        .merge(ratings_agg, on="isbn10", how="inner")
        .merge(
            lookup[["isbn10", "description", "categories"]],
            on="isbn10",
            how="left",
        )
        .rename(columns={"categories": "category"})
    )
    ds3["publication_date"] = _normalise_year(ds3["publication_date"])
    ds3["img_url"] = pd.NA

    dest = "bronze/transformed/ds3_clean.csv"
    ds3.to_csv(_p(dest), index=False)
    print(f"✓ ds3_clean → {_p(dest)}")


# ──────────────────────────────────────────────────────────────
# LOAD
# ──────────────────────────────────────────────────────────────

TARGET_COLS = [
    "isbn10", "title", "authors", "description",
    "publication_date", "img_url",
    "rating_avg", "rating_count", "category",
]


def combine_and_load() -> int:
    """
    Read both transformed CSVs from disk.
    Combine (DS2 priority), dedup on isbn10.
    Write final CSV to data/silver/.
    Returns row count.
    """
    ds2 = pd.read_csv(_p("bronze/transformed/ds2_clean.csv"))
    ds3 = pd.read_csv(_p("bronze/transformed/ds3_clean.csv"))

    library = (
        pd.concat(
            [ds2.reindex(columns=TARGET_COLS),
             ds3.reindex(columns=TARGET_COLS)],
            ignore_index=True,
        )
        .drop_duplicates(subset="isbn10", keep="first")
        .reset_index(drop=True)
    )

    dest = "silver/library_cleaned.csv"
    _ensure_dir(dest)
    library.to_csv(_p(dest), index=False)
    print(f"✓ {len(library):,} books → {_p(dest)}")
    return len(library)
