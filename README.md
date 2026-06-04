# Music Streaming Analytics Dashboard

A label-style BI pipeline that ingests music streaming data from the Last.fm REST API into Google BigQuery and serves a Looker Studio dashboard tracking plays, audience reach, genre mix, and geographic distribution.

**Live demo:** https://datastudio.google.com/reporting/059eb8a4-aef9-4f12-8ff5-f248885a7c62

## Stack

- **Source:** Last.fm REST API (artist, track, chart, and geo endpoints)
- **Warehouse:** Google BigQuery (free Sandbox tier, no billing required)
- **Visualization:** Looker Studio (live BigQuery connector)
- **Pipeline:** Python 3.13 with `google-cloud-bigquery`, `requests`, `pandas`

## What it does

`ingest.py` calls four Last.fm endpoints, normalizes the responses into pandas DataFrames, and loads each as a dated snapshot into BigQuery via load jobs. Each run appends, so the warehouse accumulates a time series of states. The Looker Studio dashboard reads live from BigQuery and aggregates across the snapshots.

## Architecture

```
Last.fm REST API
   |
   |  artist.getInfo
   |  artist.getTopTracks
   |  chart.getTopArtists
   |  geo.getTopArtists
   v
ingest.py (Python)
   |  pandas DataFrames
   |  add snapshot_date + ingested_at
   v
BigQuery (load jobs, WRITE_APPEND)
   |  music_analytics.artist_metrics
   |  music_analytics.artist_top_tracks
   |  music_analytics.global_chart_artists
   |  music_analytics.geo_top_artists
   v
Looker Studio (live BigQuery connector)
```

## Schema

Four tables, all keyed by `snapshot_date` so repeated runs build a time series:

| Table | Grain | Key fields |
|-------|-------|------------|
| `artist_metrics` | one row per roster artist per snapshot | listeners, playcount, primary_genre, all_tags, similar_artists |
| `artist_top_tracks` | one row per (artist, top track, snapshot) | track_name, rank_within_artist, listeners, playcount |
| `global_chart_artists` | one row per global rank per snapshot | rank, artist_name, listeners, playcount |
| `geo_top_artists` | one row per (country, artist rank, snapshot) | country, rank, artist_name, listeners |

## Setup

Place these in one folder along with your GCP service-account key file (`sa-key.json`):

- `ingest.py`
- `requirements.txt`
- `.env.example`

Then:

```
cp .env.example .env
# Edit .env: fill LASTFM_API_KEY and GCP_PROJECT
pip install -r requirements.txt
python ingest.py
```

Each run writes one fresh snapshot. Run it again on a different day to extend the time series.

## KPI dictionary

- **playcount**: cumulative global plays as reported by Last.fm. Used as the streams proxy. Scrobbled plays, not raw stream counts from any specific DSP.
- **listeners**: distinct listeners per Last.fm. Used as the audience reach KPI.
- **primary_genre**: top Last.fm tag on the artist. Falls back to "unknown" if no tags returned.
- **all_tags**: top five Last.fm tags, comma-joined.
- **similar_artists**: top five similar artists per Last.fm.
- **snapshot_date**: the calendar date of the ingest run. This column is what turns the schema into a time series.

## Design choices

A few decisions worth calling out:

- **Why Last.fm:** Spotify's February 2026 dev-mode changes gated new Web API apps behind a Premium subscription and removed key BI fields (popularity, followers) for the remaining apps. Last.fm provides equivalent BI signal (plays, listeners, genres, geography) through a free API with no auth flow, no Premium dependency.
- **Why append-only snapshots:** each run writes a fresh dated batch with `WRITE_APPEND` rather than overwriting. The warehouse becomes a time series of states, which is what enables the trend-over-time visualization in the dashboard.
- **Why load jobs (not DML or streaming):** the BigQuery Sandbox tier supports load jobs but blocks DML and streaming inserts. Load jobs were the only write path compatible with running this for free.
- **Why one function per table:** each `build_*` function in `ingest.py` maps one-to-one with a BigQuery table and a dashboard chart group. Source -> function -> table -> chart, with no hidden coupling.

## Limitations

- BigQuery Sandbox tables expire 60 days after creation. For permanent storage, attach a billing account.
- The pipeline is run on demand. The architecture is ready for a daily scheduler (Windows Task Scheduler, cron, or Cloud Scheduler + Cloud Run) but no scheduler is wired up in this repo.
- Last.fm playcount and listeners are scrobble-based proxies, not raw DSP stream counts.

## Author

Dhruv Patel  
MS Data Analytics, Northeastern University  
GitHub: [@DhruvPatel1704](https://github.com/DhruvPatel1704)
