
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from dotenv import load_dotenv
from sqlalchemy import URL, create_engine, text
from sqlalchemy.engine import Engine

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
LOG_DIR = BASE_DIR / "logs"

MOVIES_FILE = DATA_DIR / "movies.csv"
RATINGS_FILE = DATA_DIR / "ratings.csv"
LINKS_FILE = DATA_DIR / "links.csv"
CACHE_FILE = DATA_DIR / "omdb_cache.json"

load_dotenv(BASE_DIR / ".env", override=True)

OMDB_API_KEY = os.getenv("OMDB_API_KEY", "").strip()
DB_HOST = os.getenv("DB_HOST", "localhost").strip()
DB_PORT = int(os.getenv("DB_PORT", "3307"))
DB_USER = os.getenv("DB_USER", "root").strip()
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_NAME = os.getenv("DB_NAME", "movie_pipeline").strip()

OMDB_URL = "https://www.omdbapi.com/"
REQUEST_DELAY = 0.25
BATCH_SIZE = 5000
DEFAULT_LIMIT = 500

LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "etl.log", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger("movie_etl")


def get_engine() -> Engine:
    if not DB_PASSWORD:
        raise ValueError("DB_PASSWORD is missing from .env")

    database_url = URL.create(
        "mysql+pymysql",
        username=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        query={"charset": "utf8mb4"},
    )

    return create_engine(database_url, pool_pre_ping=True)


def extract_data():
    if not MOVIES_FILE.exists():
        raise FileNotFoundError(f"Missing file: {MOVIES_FILE}")

    if not RATINGS_FILE.exists():
        raise FileNotFoundError(f"Missing file: {RATINGS_FILE}")

    movies = pd.read_csv(MOVIES_FILE)
    ratings = pd.read_csv(RATINGS_FILE)

    links = pd.read_csv(LINKS_FILE) if LINKS_FILE.exists() else None

    logger.info("Movies loaded: %s", len(movies))
    logger.info("Ratings loaded: %s", len(ratings))

    return movies, ratings, links


def prepare_data(movies, ratings, links, limit):
    movies = movies.copy()
    ratings = ratings.copy()

    movies["movieId"] = pd.to_numeric(
        movies["movieId"], errors="coerce"
    )
    ratings["movieId"] = pd.to_numeric(
        ratings["movieId"], errors="coerce"
    )
    ratings["userId"] = pd.to_numeric(
        ratings["userId"], errors="coerce"
    )
    ratings["rating"] = pd.to_numeric(
        ratings["rating"], errors="coerce"
    )
    ratings["timestamp"] = pd.to_numeric(
        ratings["timestamp"], errors="coerce"
    )

    movies = movies.dropna(subset=["movieId", "title"])
    ratings = ratings.dropna(
        subset=["movieId", "userId", "rating", "timestamp"]
    )

    movies["movieId"] = movies["movieId"].astype(int)
    ratings["movieId"] = ratings["movieId"].astype(int)
    ratings["userId"] = ratings["userId"].astype(int)
    ratings["timestamp"] = ratings["timestamp"].astype("int64")

    rating_counts = ratings.groupby("movieId").size()

    movies["rating_count"] = (
        movies["movieId"].map(rating_counts).fillna(0).astype(int)
    )

    movies = movies.sort_values(
        ["rating_count", "movieId"],
        ascending=[False, True],
    ).head(limit).copy()

    movies["release_year"] = pd.to_numeric(
        movies["title"].str.extract(r"\((\d{4})\)\s*$")[0],
        errors="coerce",
    )

    movies["clean_title"] = movies["title"].str.replace(
        r"\s*\(\d{4}\)\s*$", "", regex=True
    ).str.strip()

    movies["genres"] = movies["genres"].fillna("").astype(str)

    if links is not None and {"movieId", "imdbId"}.issubset(links.columns):
        links = links[["movieId", "imdbId"]].copy()

        links["movieId"] = pd.to_numeric(
            links["movieId"], errors="coerce"
        )
        links["imdbId"] = pd.to_numeric(
            links["imdbId"], errors="coerce"
        )

        links = links.dropna(subset=["movieId", "imdbId"])
        links["movieId"] = links["movieId"].astype(int)
        links["imdb_id"] = (
            links["imdbId"].astype("int64").astype(str).str.zfill(7)
        )
        links["imdb_id"] = "tt" + links["imdb_id"]

        movies = movies.merge(
            links[["movieId", "imdb_id"]],
            on="movieId",
            how="left",
        )
    else:
        movies["imdb_id"] = None

    selected_ids = movies["movieId"].tolist()

    ratings = ratings[
        ratings["movieId"].isin(selected_ids)
    ].copy()

    logger.info("Selected movies: %s", len(movies))
    logger.info("Matching ratings: %s", len(ratings))

    return movies, ratings


def load_cache():
    if not CACHE_FILE.exists():
        return {}

    try:
        with CACHE_FILE.open("r", encoding="utf-8") as file:
            return json.load(file)
    except (json.JSONDecodeError, OSError):
        logger.warning("Cache could not be read. Starting a new cache.")
        return {}


def save_cache(cache):
    temporary_file = CACHE_FILE.with_suffix(".tmp")

    with temporary_file.open("w", encoding="utf-8") as file:
        json.dump(cache, file, indent=2, ensure_ascii=False)

    temporary_file.replace(CACHE_FILE)


def fetch_omdb(movie, cache, session):
    movie_id = str(int(movie["movieId"]))

    if movie_id in cache:
        return cache[movie_id]

    if not OMDB_API_KEY:
        raise ValueError("OMDB_API_KEY is missing from .env")

    params = {
        "apikey": OMDB_API_KEY,
        "plot": "full",
    }

    imdb_id = movie.get("imdb_id")

    if pd.notna(imdb_id) and str(imdb_id).strip():
        params["i"] = str(imdb_id).strip()
    else:
        params["t"] = str(movie["clean_title"])

        if pd.notna(movie["release_year"]):
            params["y"] = str(int(movie["release_year"]))

    response = session.get(
        OMDB_URL,
        params=params,
        timeout=20,
    )

    response.raise_for_status()
    result = response.json()

    if result.get("Response") == "False":
        error = result.get("Error", "Unknown OMDb error")

        if "request limit reached" in error.lower():
            raise RuntimeError(
                "OMDb daily request limit reached. Stop and rerun after reset."
            )

        if "invalid api key" in error.lower():
            raise RuntimeError(
                "OMDb rejected the API key. Check your local .env file."
            )

        logger.info(
            "No OMDb match for %s: %s",
            movie["title"],
            error,
        )

        cache[movie_id] = {
            "Response": "False",
            "Error": error,
        }

        return cache[movie_id]

    cache[movie_id] = result
    return result


def enrich_data(movies):
    cache = load_cache()
    results = []
    session = requests.Session()
    quota_reached = False

    try:
        for index, (_, movie) in enumerate(
            movies.iterrows(), start=1
        ):
            movie_id = str(int(movie["movieId"]))

            if movie_id in cache:
                result = cache[movie_id]
            else:
                try:
                    result = fetch_omdb(movie, cache, session)
                    save_cache(cache)
                    time.sleep(REQUEST_DELAY)
                except RuntimeError as error:
                    if "request limit reached" in str(error).lower():
                        logger.error("%s", error)
                        quota_reached = True
                        break
                    raise
                except requests.RequestException as error:
                    logger.warning(
                        "API request failed for %s: %s",
                        movie["title"],
                        error,
                    )
                    result = {}

            if result.get("Response") == "True":
                votes = str(result.get("imdbVotes", "")).replace(",", "")

                try:
                    votes = int(votes)
                except (ValueError, TypeError):
                    votes = None

                try:
                    imdb_rating = float(result.get("imdbRating"))
                except (ValueError, TypeError):
                    imdb_rating = None

                results.append({
                    "movieId": int(movie["movieId"]),
                    "imdb_id": result.get("imdbID"),
                    "director": result.get("Director"),
                    "plot": result.get("Plot"),
                    "box_office": result.get("BoxOffice"),
                    "imdb_rating": imdb_rating,
                    "imdb_votes": votes,
                })
            else:
                results.append({
                    "movieId": int(movie["movieId"]),
                    "imdb_id": movie.get("imdb_id"),
                    "director": None,
                    "plot": None,
                    "box_office": None,
                    "imdb_rating": None,
                    "imdb_votes": None,
                })

            if index % 50 == 0:
                logger.info(
                    "Processed %s of %s movies",
                    index,
                    len(movies),
                )

    finally:
        session.close()
        save_cache(cache)

    enrichment = pd.DataFrame(results)

    if enrichment.empty:
        enrichment = pd.DataFrame(
            columns=[
                "movieId", "imdb_id", "director", "plot",
                "box_office", "imdb_rating", "imdb_votes",
            ]
        )

    enriched = movies.merge(
        enrichment,
        on="movieId",
        how="left",
        suffixes=("", "_api"),
    )

    if "imdb_id_api" in enriched.columns:
        enriched["imdb_id"] = enriched["imdb_id_api"].combine_first(
            enriched["imdb_id"]
        )
        enriched.drop(columns=["imdb_id_api"], inplace=True)

    if quota_reached:
        logger.warning(
            "Some movies have not yet been enriched. "
            "Rerun after the OMDb quota resets."
        )

    return enriched


def clean_text(value, max_length=None):
    if value is None or pd.isna(value):
        return None

    value = str(value).strip()

    if not value or value.upper() == "N/A":
        return None

    if max_length:
        value = value[:max_length]

    return value


def safe_int(value):
    try:
        if value is None or pd.isna(value):
            return None
        return int(value)
    except (ValueError, TypeError):
        return None


def safe_float(value):
    try:
        if value is None or pd.isna(value):
            return None
        return float(value)
    except (ValueError, TypeError):
        return None


def load_data(engine, movies, ratings):
    movie_records = []
    genre_names = set()
    genre_pairs = []

    for _, row in movies.iterrows():
        movie_id = int(row["movieId"])

        movie_records.append({
            "movie_id": movie_id,
            "title": clean_text(row["title"], 500) or f"Movie {movie_id}",
            "release_year": safe_int(row["release_year"]),
            "imdb_id": clean_text(row.get("imdb_id"), 20),
            "director": clean_text(row.get("director"), 255),
            "plot": clean_text(row.get("plot")),
            "box_office": clean_text(row.get("box_office"), 50),
            "imdb_rating": safe_float(row.get("imdb_rating")),
            "imdb_votes": safe_int(row.get("imdb_votes")),
        })

        for genre in str(row["genres"]).split("|"):
            genre = genre.strip()

            if genre and genre != "(no genres listed)":
                genre_names.add(genre)
                genre_pairs.append((movie_id, genre))

    rating_records = [
        {
            "user_id": int(row.userId),
            "movie_id": int(row.movieId),
            "rating": float(row.rating),
            "rated_at": int(row.timestamp),
        }
        for row in ratings.itertuples(index=False)
    ]

    upsert_movies = text("""
        INSERT INTO movies
        (movie_id, title, release_year, imdb_id, director, plot,
         box_office, imdb_rating, imdb_votes)
        VALUES
        (:movie_id, :title, :release_year, :imdb_id, :director, :plot,
         :box_office, :imdb_rating, :imdb_votes)
        ON DUPLICATE KEY UPDATE
        title = VALUES(title),
        release_year = VALUES(release_year),
        imdb_id = COALESCE(VALUES(imdb_id), imdb_id),
        director = VALUES(director),
        plot = VALUES(plot),
        box_office = VALUES(box_office),
        imdb_rating = VALUES(imdb_rating),
        imdb_votes = VALUES(imdb_votes)
    """)

    selected_ids = movies["movieId"].astype(int).tolist()

    with engine.begin() as connection:
        for start in range(0, len(movie_records), BATCH_SIZE):
            connection.execute(
                upsert_movies,
                movie_records[start:start + BATCH_SIZE],
            )

        if genre_names:
            connection.execute(
                text("""
                    INSERT IGNORE INTO genres (genre_name)
                    VALUES (:genre_name)
                """),
                [{"genre_name": name} for name in sorted(genre_names)],
            )

        genre_lookup = {
            row.genre_name: row.genre_id
            for row in connection.execute(
                text("SELECT genre_id, genre_name FROM genres")
            ).fetchall()
        }

        for start in range(0, len(selected_ids), 500):
            batch = selected_ids[start:start + 500]
            placeholders = ", ".join(
                f":id_{i}" for i in range(len(batch))
            )
            params = {
                f"id_{i}": value
                for i, value in enumerate(batch)
            }

            connection.execute(
                text(
                    f"DELETE FROM movie_genres "
                    f"WHERE movie_id IN ({placeholders})"
                ),
                params,
            )

            connection.execute(
                text(
                    f"DELETE FROM ratings "
                    f"WHERE movie_id IN ({placeholders})"
                ),
                params,
            )

        mappings = [
            {
                "movie_id": movie_id,
                "genre_id": genre_lookup[genre],
            }
            for movie_id, genre in genre_pairs
            if genre in genre_lookup
        ]

        if mappings:
            connection.execute(
                text("""
                    INSERT IGNORE INTO movie_genres
                    (movie_id, genre_id)
                    VALUES (:movie_id, :genre_id)
                """),
                mappings,
            )

        insert_rating = text("""
            INSERT INTO ratings
            (user_id, movie_id, rating, rated_at)
            VALUES (:user_id, :movie_id, :rating, :rated_at)
        """)

        for start in range(0, len(rating_records), BATCH_SIZE):
            connection.execute(
                insert_rating,
                rating_records[start:start + BATCH_SIZE],
            )

    logger.info("Movies loaded: %s", len(movie_records))
    logger.info("Ratings loaded: %s", len(rating_records))
    logger.info("Genre mappings loaded: %s", len(mappings))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=DEFAULT_LIMIT)
    parser.add_argument("--test-api", action="store_true")
    args = parser.parse_args()

    if not 1 <= args.limit <= DEFAULT_LIMIT:
        raise ValueError("Movie limit must be between 1 and 500.")

    if args.test_api:
        if not OMDB_API_KEY:
            raise ValueError("OMDB_API_KEY is missing from .env")

        response = requests.get(
            OMDB_URL,
            params={
                "apikey": OMDB_API_KEY,
                "t": "The Matrix",
                "y": "1999",
            },
            timeout=20,
        )
        response.raise_for_status()
        result = response.json()
        print(json.dumps(result, indent=2))

        if result.get("Response") != "True":
            raise RuntimeError(
                f"OMDb test failed: {result.get('Error')}"
            )

        print("OMDb API test successful.")
        return

    logger.info("Starting MovieLens + OMDb ETL")

    movies, ratings, links = extract_data()
    selected_movies, selected_ratings = prepare_data(
        movies, ratings, links, args.limit
    )

    engine = get_engine()

    with engine.connect() as connection:
        connection.execute(text("SELECT 1"))

    logger.info("MySQL connection successful")

    enriched_movies = enrich_data(selected_movies)

    load_data(engine, enriched_movies, selected_ratings)

    engine.dispose()

    logger.info("ETL pipeline completed successfully")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("ETL pipeline failed")
        sys.exit(1)
