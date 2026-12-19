
# Movie Data Engineering Pipeline

## Project Overview

This project implements an end-to-end ETL pipeline using Python, Pandas, the OMDb API, and MySQL.

It extracts movie and rating data from the MovieLens dataset, cleans and transforms the data, enriches movie information using the OMDb API, and loads the processed data into a relational MySQL database.

## Technologies Used

- Python
- Pandas
- OMDb API
- MySQL
- SQLAlchemy
- PyMySQL
- Requests
- python-dotenv

## Project Structure

```text
movie-data-pipeline/
│
├── data/
│   ├── movies.csv
│   ├── ratings.csv
│   └── omdb_cache.json
│
├── src/
│   └── etl.py
│
├── sql/
│   ├── schema.sql
│   └── queries.sql
│
├── logs/
├── .env
├── .gitignore
├── requirements.txt
└── README.md
```

## ETL Workflow

1. Extract movie and rating data from MovieLens CSV files.
2. Clean and transform the extracted data using Pandas.
3. Select the 500 movies with the highest number of ratings.
4. Enrich movie details using the OMDb API.
5. Cache API responses to reduce repeated requests.
6. Load the processed data into MySQL tables.
7. Execute SQL queries to analyze the movie data.

## Database Schema

The database contains four tables:

- **movies:** Movie details and OMDb information.
- **genres:** Unique movie genres.
- **movie_genres:** Mapping between movies and genres.
- **ratings:** User ratings and timestamps.

## Setup Instructions

### 1. Install dependencies

```bash
python -m pip install -r requirements.txt
```

### 2. Configure environment variables

Create a `.env` file in the project root.

Add your OMDb API key and MySQL connection details.

### 3. Prepare the database

Create the MySQL database and execute:

```text
sql/schema.sql
```

### 4. Run the ETL pipeline

From the project root, execute:

```bash
python src/etl.py
```

To process a smaller dataset for testing:

```bash
python src/etl.py --limit 10
```

## SQL Analysis

The project includes queries to identify:

1. Movie with the highest average rating.
2. Top five genres by average rating.
3. Director with the most movies.
4. Average movie rating by release year.

## Key Features

- End-to-end ETL workflow.
- Data cleaning and transformation.
- External API integration.
- API response caching.
- Relational database design.
- SQL-based data analysis.
- Environment variable-based configuration.
