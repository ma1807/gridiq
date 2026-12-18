import argparse
import sys
from datetime import timedelta

import nflreadpy
import polars as pl

from gridiq import db

FIRST_PBP_SEASON = 1999  # earliest season nflverse publishes play-by-play for

# A game missing from a download made at least this long after it was played is
# treated as unavailable from nflverse, and stops triggering reloads. Missing
# games more recent than that are retried on every run.
UNAVAILABLE_AFTER = timedelta(days=7)


class IngestError(RuntimeError):
    """A download from nflverse failed; the message says what to do about it."""


def _fetch(what: str, load):
    """Run an nflreadpy load, turning its download failures into IngestError.

    nflreadpy raises ConnectionError for network problems and a ValueError
    starting "Failed to parse data from" for downloads it can't read.
    """
    try:
        return load()
    except ConnectionError as e:
        raise IngestError(
            f"Couldn't download {what} from nflverse (network problem). "
            "Check your internet connection and rerun."
        ) from e
    except ValueError as e:
        if not str(e).startswith("Failed to parse data from"):
            raise
        raise IngestError(
            f"The download of {what} from nflverse couldn't be read. Try again later."
        ) from e


def load_played_games() -> pl.DataFrame:
    """Every game with a final score since FIRST_PBP_SEASON: game_id, season, gameday."""
    schedule = _fetch("the schedule", nflreadpy.load_schedules)
    return (
        schedule.filter(
            pl.col("home_score").is_not_null() & (pl.col("season") >= FIRST_PBP_SEASON)
        )
        .select("game_id", "season", pl.col("gameday").str.to_date())
    )


def download_season(season: int) -> pl.DataFrame:
    """Fetch one season of play-by-play with nflreadpy.

    Columns that are entirely empty this season are dropped: stored as-is they'd
    get the wrong type (e.g. cpoe is empty before 2006 and would become text).
    The column is added with its real type by the first season that has values.
    """
    df = _fetch(f"the {season} season", lambda: nflreadpy.load_pbp([season]))
    return df.select([col for col in df.columns if df[col].null_count() < df.height])


def find_incomplete_seasons(con, played: pl.DataFrame) -> dict[int, list[str]]:
    """Seasons with played games that aren't stored, mapped to those game_ids.

    Games recorded as unavailable from nflverse are skipped, but only if they were
    checked at least UNAVAILABLE_AFTER after being played.
    """
    stored = db.get_stored_game_ids(con)
    unavailable = db.get_unavailable_games(con)
    incomplete: dict[int, list[str]] = {}
    for game_id, season, gameday in played.iter_rows():
        if game_id in stored:
            continue
        checked_on = unavailable.get(game_id)
        if checked_on is not None and checked_on >= gameday + UNAVAILABLE_AFTER:
            continue
        incomplete.setdefault(season, []).append(game_id)
    return dict(sorted(incomplete.items()))


def ingest(db_path: str = db.DEFAULT_DB_PATH) -> None:
    """Load every season that has played games missing from the database.

    Completeness is checked game by game against nflverse's schedule, so new games
    in the current season, and any gaps in past seasons, trigger a reload.

    If a download fails or the run is interrupted, the exception gets a
    seasons_saved attribute saying how many seasons were saved before it.
    """
    if db.ensure_database(db_path):
        print(f"Created new database at {db_path}")
    else:
        print(f"Using existing database at {db_path}")

    progress = {"saved": 0, "line_open": False}
    try:
        with db.get_connection(db_path) as con:
            _ingest(con, progress)
    except (IngestError, KeyboardInterrupt) as e:
        if progress["line_open"]:
            print()  # finish the "downloading..." line before the error message
        e.seasons_saved = progress["saved"]
        raise


def _ingest(con, progress: dict) -> None:
    """The body of ingest(), with an open connection; updates progress as it goes."""
    db.ensure_schema(con)
    played = load_played_games()
    seasons = played["season"].unique().sort().to_list()
    print(f"Checking {len(seasons)} seasons ({seasons[0]}–{seasons[-1]}) against the schedule...")

    incomplete = find_incomplete_seasons(con, played)
    stored = db.get_stored_game_ids(con)
    for season, missing in incomplete.items():
        season_games = played.filter(pl.col("season") == season)["game_id"].to_list()
        if not any(game_id in stored for game_id in season_games):
            reason = "not loaded yet"
        else:
            reason = f"{len(missing)} played game{'s' if len(missing) != 1 else ''} not stored"
        print(f"{season}: {reason}, downloading...", end=" ", flush=True)
        progress["line_open"] = True

        df = download_season(season)
        if df.height == 0:
            print("no plays published yet, skipped")
            progress["line_open"] = False
            continue
        downloaded = set(df["game_id"].unique().to_list())
        unavailable = [game_id for game_id in season_games if game_id not in downloaded]
        db.save_season(con, season, df, unavailable)
        print(f"saved {df.height:,} plays")
        progress["line_open"] = False
        progress["saved"] += 1
        if unavailable:
            print(f"  {len(unavailable)} game{'s' if len(unavailable) != 1 else ''} "
                  f"not in nflverse's play-by-play yet: {', '.join(unavailable)}")

    n_unavailable = len(db.get_unavailable_games(con))
    if not incomplete:
        note = f" ({n_unavailable} games unavailable from nflverse)" if n_unavailable else ""
        print(f"All {len(seasons)} seasons complete{note}.")

    built = db.build_views(con)
    if "plays" in built:
        print(f"Views rebuilt: plays ({db.count_rows(con, 'plays'):,} plays)"
              + (", plays_core" if "plays_core" in built else ""))
    for view, wanted in [("plays", db.PLAYS_FILTER_COLUMNS),
                         ("plays_core", db.CORE_COLUMNS)]:
        if view not in built:
            missing_cols = db.missing_columns(con, wanted)
            noun = "column" if len(missing_cols) == 1 else "columns"
            print(f"{view} not built: plays_raw has no {', '.join(missing_cols)} "
                  f"{noun} yet (load more seasons)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Load NFL play-by-play into DuckDB")
    parser.add_argument("--db", default=db.DEFAULT_DB_PATH,
                        help=f"database file to write to (default: {db.DEFAULT_DB_PATH})")
    args = parser.parse_args()
    try:
        ingest(args.db)
    except (IngestError, KeyboardInterrupt) as e:
        saved = getattr(e, "seasons_saved", 0)
        if saved:
            after = f" {saved} season{'s' if saved != 1 else ''} saved before that; rerun to continue."
        else:
            after = " No seasons were saved; rerun to try again."
        message = "Stopped." if isinstance(e, KeyboardInterrupt) else f"Error: {e}"
        sys.exit(message + after)
    except (db.DatabaseLockedError, IsADirectoryError, PermissionError) as e:
        sys.exit(f"Error: {e}")


if __name__ == "__main__":
    main()
