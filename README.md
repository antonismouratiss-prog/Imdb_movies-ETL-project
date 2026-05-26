# IMDB Movies ELT Pipeline

End-to-end data pipeline built on **Databricks** using **Apache Spark** and the **Databricks Pipelines (DLT)** framework. The pipeline ingests a raw IMDB movies CSV file, applies multi-stage data cleaning and transformation, and produces a set of analytical Gold tables ready for dashboard consumption.

---

## Dataset

**Source:** [Movies Dataset for Feature Extraction & Prediction](https://www.kaggle.com/datasets/bharatnatrayn/movies-dataset-for-feature-extracion-prediction) — Kaggle, by Bharat Natrayn.

The dataset contains IMDB movie records with fields including title, year, rating, runtime, gross revenue, genre, director, and cast. The raw file is stored as `movies.csv` in a Unity Catalog Volume before ingestion.

---

## Architecture

The pipeline follows a **Medallion Architecture** (Bronze → Silver → Gold), where each layer has a well-defined responsibility and is implemented as a `materialized_view` using the `pyspark.pipelines` API.

```
movies.csv (Unity Catalog Volume)
        │
        ▼
┌──────────────────┐
│   BRONZE LAYER   │  Raw ingestion
│   bronze_raw     │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│   SILVER LAYER   │  Cleaning & transformation
│  silver_cleaned  │
└────────┬─────────┘
         │
         ▼
┌──────────────────────────────────────────┐
│              GOLD LAYER                  │  Analytical views
│  gross_vs_rating  │  year_rating         │
│  year_gross       │  movies_per_director │
│  best_rated_per_director                 │
│  highest_grossing_per_director           │
└──────────────────────────────────────────┘
```

---

## Pipeline Details

### Bronze Layer — Raw Ingestion

Reads `movies.csv` (sourced from [Kaggle](https://www.kaggle.com/datasets/bharatnatrayn/movies-dataset-for-feature-extracion-prediction)) directly from a **Unity Catalog Volume** using Spark's CSV reader. The following reader options are set deliberately to handle quirks in the source file:

- `multiLine=True` — accommodates embedded newline characters within quoted fields
- `escape='"'` — correctly handles double-quoted fields containing commas
- Schema is inferred automatically via `inferSchema=True`

**Target:** `imdb_movies.bronze.bronze_raw`

---

### Silver Layer — Data Cleaning & Transformation

All transformations are applied in a single materialized view reading from the Bronze table. The following steps are performed in sequence:

**Embedded newline removal**
The multiline CSV parser can leave `\n` characters inside string values. These are stripped from all relevant string columns (`MOVIES`, `YEAR`, `STARS`, `GROSS`) using `regexp_replace` before any downstream processing.

**Column pruning**
Columns not needed for analysis (`ONE-LINE`, `GENRE`, `VOTES`) are dropped to reduce schema noise.

**Null filtering**
Records with a null `RATING` value are filtered out, as rating is a core analytical dimension.

**Title normalisation**
Leading and trailing whitespace is removed from movie titles using `trim`.

**Gross revenue parsing**
The `GROSS` column arrives as a formatted string (e.g. `$123.4M`). All non-numeric characters are stripped via regex and the result is cast to `double`.

**Director extraction**
Director names are parsed out of the free-text `STARS` column using a regex split on the `Director:` token and the `|` pipe delimiter. The `STARS` column is dropped after extraction.

**Year parsing and series handling**
The `YEAR` column contains mixed content: plain years, year ranges for TV series (e.g. `2010–2018`), and noise tokens like `TV-MOVIE` or roman numerals. The transformation:
1. Strips all characters except digits and the en-dash (`–`)
2. Splits on `–` to produce `StartYear` and `EndYear` columns
3. Sets `YEAR` to `StartYear`, keeping only the start of any range
4. Casts to `int` and filters out any records where the year could not be parsed

**Deduplication**
A `distinct()` call removes any fully duplicate records introduced by the source file or parsing.

**Column renaming**
Columns are renamed to clean, consistent names: `Movie_title`, `Year`, `Rating`, `Gross`, `RunTime`, `Director`.

**Target:** `imdb_movies.silver.silver_cleaned`

---

### Gold Layer — Analytical Views

Each Gold table is a purpose-built materialized view derived from the Silver table, scoped to a specific dashboard metric.

| Table | Description |
|---|---|
| `gold_gross_vs_rating` | Per-movie gross revenue and rating, filtered to records where both values are present. Intended for scatter plot visualisation. |
| `gold_year_rating` | Best rated movie per year, for bar chart visualisation. |
| `gold_year_gross` | Highest grossing movie per year, for bar chart visualisation. |
| `gold_movies_per_director` | Count of movies per director, ordered descending. Intended for pie/bar chart visualisation. |
| `gold_best_rated_per_director` | Single best rated movie per director, resolved via `row_number()` window function partitioned by director and ordered by rating descending. |
| `gold_highest_grossing_per_director` | Single highest grossing movie per director, resolved via `row_number()` window function partitioned by director and ordered by gross revenue descending. |

**Target:** `imdb_movies.gold.*`

---

## Tech Stack

- **Platform:** Databricks
- **Processing:** Apache Spark (PySpark)
- **Pipeline framework:** Databricks Pipelines (`pyspark.pipelines`) — materialized views
- **Storage:** Unity Catalog (Volume for source file, Delta tables for all layers)
- **Language:** Python 3

---

## Project Structure

```
imdb_movies_pipeline.ipynb   # Main pipeline notebook (Bronze → Silver → Gold)
```

---

## Setup

1. Upload `movies.csv` to a Unity Catalog Volume at:
   `dbfs:/Volumes/imdb_movies/default/imdb_volume/movies.csv`

2. Ensure the following catalogs/schemas exist or will be created by the pipeline:
   - `imdb_movies.bronze`
   - `imdb_movies.silver`
   - `imdb_movies.gold`

3. Run the notebook as a Databricks Pipeline to materialise all views in order.
