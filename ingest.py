#!/usr/bin/env python3
"""
Music Streaming Analytics - ingestion pipeline.

Source: Last.fm REST API (artists, top tracks, charts, geographic reach)
Sink:   Google BigQuery (Sandbox-compatible, uses load jobs only)

Each run writes a dated snapshot, so the Looker Studio dashboard can show
trends across reporting cycles instead of a single point in time.

Tables produced
  artist_metrics        roster-level snapshot: listeners, playcount, genres
  artist_top_tracks     top tracks per artist with track-level reach/plays
  global_chart_artists  worldwide chart context
  geo_top_artists       audience reach by country (the BI differentiator)
"""

import os
import time
import logging
import datetime as dt
from typing import Any

import requests
import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("ingest")

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------
LASTFM_API_KEY = os.environ["LASTFM_API_KEY"]
GCP_PROJECT = os.environ["GCP_PROJECT"]
BQ_DATASET = os.environ.get("BQ_DATASET", "music_analytics")
BQ_LOCATION = os.environ.get("BQ_LOCATION", "US")

LASTFM_API = "https://ws.audioscrobbler.com/2.0/"

# The roster of artists the dashboard tracks. Swap freely.
ROSTER = [
    "Taylor Swift", "The Weeknd", "Drake", "Ariana Grande",
    "Ed Sheeran", "Billie Eilish", "Bad Bunny", "Adele",
    "Olivia Rodrigo", "BTS",
]

# Countries used for the geographic-reach view.
COUNTRIES = ["United States", "United Kingdom", "Brazil", "Germany", "Japan"]

TOP_TRACKS_PER_ARTIST = 10
GEO_LIMIT_PER_COUNTRY = 20
GLOBAL_CHART_LIMIT = 50

SNAPSHOT_DATE = dt.date.today()
INGESTED_AT = dt.datetime.now(dt.timezone.utc)


# ----------------------------------------------------------------------------
# Last.fm helpers
# ----------------------------------------------------------------------------
def lastfm(method: str, **params: Any) -> dict:
    """One Last.fm GET. Light pacing so we don't trip rate limits."""
    params.update({"method": method, "api_key": LASTFM_API_KEY, "format": "json"})
    r = requests.get(LASTFM_API, params=params, timeout=20)
    r.raise_for_status()
    time.sleep(0.15)
    return r.json()


def to_int(v: Any) -> int:
    """Last.fm returns numbers as strings, sometimes with commas. Normalize."""
    try:
        return int(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return 0


# ----------------------------------------------------------------------------
# Build dataframes (one function per table keeps the pipeline easy to explain)
# ----------------------------------------------------------------------------
def build_artist_metrics() -> pd.DataFrame:
    rows = []
    for name in ROSTER:
        log.info("artist.getInfo: %s", name)
        try:
            data = lastfm("artist.getInfo", artist=name).get("artist", {})
        except Exception as e:
            log.warning("Skip %s: %s", name, e)
            continue
        stats = data.get("stats", {})
        tags = [t["name"] for t in data.get("tags", {}).get("tag", [])][:5]
        similar = [s["name"] for s in data.get("similar", {}).get("artist", [])][:5]
        rows.append({
            "snapshot_date": SNAPSHOT_DATE,
            "ingested_at": INGESTED_AT,
            "artist_name": data.get("name", name),
            "listeners": to_int(stats.get("listeners")),
            "playcount": to_int(stats.get("playcount")),
            "primary_genre": tags[0] if tags else "unknown",
            "all_tags": ", ".join(tags),
            "similar_artists": ", ".join(similar),
        })
    return pd.DataFrame(rows)


def build_artist_top_tracks() -> pd.DataFrame:
    rows = []
    for name in ROSTER:
        log.info("artist.getTopTracks: %s", name)
        try:
            data = lastfm("artist.getTopTracks", artist=name,
                          limit=TOP_TRACKS_PER_ARTIST).get("toptracks", {})
        except Exception as e:
            log.warning("Skip top tracks for %s: %s", name, e)
            continue
        for rank, t in enumerate(data.get("track", []), start=1):
            rows.append({
                "snapshot_date": SNAPSHOT_DATE,
                "ingested_at": INGESTED_AT,
                "artist_name": name,
                "track_name": t.get("name", ""),
                "rank_within_artist": rank,
                "listeners": to_int(t.get("listeners")),
                "playcount": to_int(t.get("playcount")),
            })
    return pd.DataFrame(rows)


def build_global_chart_artists() -> pd.DataFrame:
    log.info("chart.getTopArtists (global)")
    data = lastfm("chart.getTopArtists", limit=GLOBAL_CHART_LIMIT).get("artists", {})
    rows = []
    for rank, a in enumerate(data.get("artist", []), start=1):
        rows.append({
            "snapshot_date": SNAPSHOT_DATE,
            "ingested_at": INGESTED_AT,
            "rank": rank,
            "artist_name": a.get("name", ""),
            "listeners": to_int(a.get("listeners")),
            "playcount": to_int(a.get("playcount")),
        })
    return pd.DataFrame(rows)


def build_geo_top_artists() -> pd.DataFrame:
    rows = []
    for country in COUNTRIES:
        log.info("geo.getTopArtists: %s", country)
        try:
            data = lastfm("geo.getTopArtists", country=country,
                          limit=GEO_LIMIT_PER_COUNTRY).get("topartists", {})
        except Exception as e:
            log.warning("Skip geo for %s: %s", country, e)
            continue
        for rank, a in enumerate(data.get("artist", []), start=1):
            rows.append({
                "snapshot_date": SNAPSHOT_DATE,
                "ingested_at": INGESTED_AT,
                "country": country,
                "rank": rank,
                "artist_name": a.get("name", ""),
                "listeners": to_int(a.get("listeners")),
            })
    return pd.DataFrame(rows)


# ----------------------------------------------------------------------------
# BigQuery schemas + loader
# ----------------------------------------------------------------------------
SCHEMAS = {
    "artist_metrics": [
        bigquery.SchemaField("snapshot_date", "DATE"),
        bigquery.SchemaField("ingested_at", "TIMESTAMP"),
        bigquery.SchemaField("artist_name", "STRING"),
        bigquery.SchemaField("listeners", "INT64"),
        bigquery.SchemaField("playcount", "INT64"),
        bigquery.SchemaField("primary_genre", "STRING"),
        bigquery.SchemaField("all_tags", "STRING"),
        bigquery.SchemaField("similar_artists", "STRING"),
    ],
    "artist_top_tracks": [
        bigquery.SchemaField("snapshot_date", "DATE"),
        bigquery.SchemaField("ingested_at", "TIMESTAMP"),
        bigquery.SchemaField("artist_name", "STRING"),
        bigquery.SchemaField("track_name", "STRING"),
        bigquery.SchemaField("rank_within_artist", "INT64"),
        bigquery.SchemaField("listeners", "INT64"),
        bigquery.SchemaField("playcount", "INT64"),
    ],
    "global_chart_artists": [
        bigquery.SchemaField("snapshot_date", "DATE"),
        bigquery.SchemaField("ingested_at", "TIMESTAMP"),
        bigquery.SchemaField("rank", "INT64"),
        bigquery.SchemaField("artist_name", "STRING"),
        bigquery.SchemaField("listeners", "INT64"),
        bigquery.SchemaField("playcount", "INT64"),
    ],
    "geo_top_artists": [
        bigquery.SchemaField("snapshot_date", "DATE"),
        bigquery.SchemaField("ingested_at", "TIMESTAMP"),
        bigquery.SchemaField("country", "STRING"),
        bigquery.SchemaField("rank", "INT64"),
        bigquery.SchemaField("artist_name", "STRING"),
        bigquery.SchemaField("listeners", "INT64"),
    ],
}


def load_table(client: bigquery.Client, df: pd.DataFrame, table: str) -> None:
    if df.empty:
        log.warning("Empty dataframe for %s, skipping.", table)
        return
    table_id = f"{GCP_PROJECT}.{BQ_DATASET}.{table}"
    job = client.load_table_from_dataframe(
        df, table_id,
        job_config=bigquery.LoadJobConfig(
            schema=SCHEMAS[table],
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        ),
    )
    job.result()
    log.info("Loaded %d rows -> %s", len(df), table_id)


# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main() -> None:
    client = bigquery.Client(project=GCP_PROJECT, location=BQ_LOCATION)
    client.create_dataset(BQ_DATASET, exists_ok=True)
    log.info("Dataset ready: %s.%s", GCP_PROJECT, BQ_DATASET)

    log.info("=== artist_metrics (%d artists) ===", len(ROSTER))
    load_table(client, build_artist_metrics(), "artist_metrics")

    log.info("=== artist_top_tracks ===")
    load_table(client, build_artist_top_tracks(), "artist_top_tracks")

    log.info("=== global_chart_artists ===")
    load_table(client, build_global_chart_artists(), "global_chart_artists")

    log.info("=== geo_top_artists (%d countries) ===", len(COUNTRIES))
    load_table(client, build_geo_top_artists(), "geo_top_artists")

    log.info("Done. Snapshot date = %s", SNAPSHOT_DATE)


if __name__ == "__main__":
    main()
