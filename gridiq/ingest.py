import argparse

import duckdb
import nflreadpy
import polars as pl

FIRST_PBP_SEASON = 1999  # earliest season nflverse publishes play-by-play for

# Columns exposed by the plays_core view.
CORE_COLUMNS = [
    "season", "week", "game_id", "posteam", "defteam",
    "down", "ydstogo", "yardline_100", "qtr", "wp",
    "pass", "rush", "epa", "success", "cpoe", "xpass", "pass_oe",
    "yards_gained", "drive", "fixed_drive_result",
    "third_down_converted", "third_down_failed",
    "play_type",
]


def download_season(season: int) -> pl.DataFrame:
    """Fetch one season of play-by-play with nflreadpy."""
    df = nflreadpy.load_pbp([season])
    # Columns that are entirely null come back with polars' Null dtype, which
    # DuckDB can't store as a table column. Give them a concrete type.
    null_cols = [name for name, dtype in df.schema.items() if dtype == pl.Null]
    if null_cols:
        df = df.with_columns(pl.col(null_cols).cast(pl.Utf8))
    return df


def _table_exists(con, name: str) -> bool:
    return con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_name = ?", [name]
    ).fetchone()[0] > 0


def load_raw(con, season: int, df) -> None:
    """Write raw plays into plays_raw and record the season in loaded_seasons."""
    con.register("season_df", df)
    try:
        if not _table_exists(con, "plays_raw"):
            con.execute("CREATE TABLE plays_raw AS SELECT * FROM season_df")
        else:
            # Columns can differ between seasons: add any the table doesn't have yet.
            existing = {row[0] for row in con.execute("DESCRIBE plays_raw").fetchall()}
            for col, col_type, *_ in con.execute("DESCRIBE season_df").fetchall():
                if col not in existing:
                    con.execute(f'ALTER TABLE plays_raw ADD COLUMN "{col}" {col_type}')
            con.execute("DELETE FROM plays_raw WHERE season = ?", [season])
            con.execute("INSERT INTO plays_raw BY NAME SELECT * FROM season_df")

        con.execute(
            "INSERT OR REPLACE INTO loaded_seasons VALUES (?, ?, current_timestamp)",
            [season, df.height],
        )
    finally:
        con.unregister("season_df")


def build_clean_view(con) -> None:
    """Create the cleaned plays view (pass/rush only, no kneels/spikes, epa not null)
    and plays_core, the same rows limited to CORE_COLUMNS."""
    con.execute(
        """
        CREATE OR REPLACE VIEW plays AS
        SELECT *
        FROM plays_raw
        WHERE play_type IN ('pass', 'run')
          AND coalesce(qb_kneel, 0) = 0
          AND coalesce(qb_spike, 0) = 0
          AND epa IS NOT NULL
        """
    )
    # Same rows as plays, trimmed to the columns most analysis needs.
    column_list = ", ".join(f'"{col}"' for col in CORE_COLUMNS)
    con.execute(f"CREATE OR REPLACE VIEW plays_core AS SELECT {column_list} FROM plays")


def all_seasons() -> list[int]:
    """Every season nflverse has play-by-play for, through the current one."""
    return list(range(FIRST_PBP_SEASON, nflreadpy.get_current_season() + 1))


def ingest(db_path: str = "gridiq.duckdb", seasons: list[int] | None = None) -> None:
    """Load every season that isn't already loaded, then rebuild the clean views.

    The current season is always reloaded, since it gains new weeks as it's played.
    seasons defaults to every season; passing a short list is meant for tests.
    """
    if seasons is None:
        seasons = all_seasons()
    current_season = nflreadpy.get_current_season()
    con = duckdb.connect(db_path)
    try:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS loaded_seasons (
                season    INTEGER PRIMARY KEY,
                n_plays   INTEGER,
                loaded_at TIMESTAMP
            )
            """
        )
        already = {row[0] for row in con.execute("SELECT season FROM loaded_seasons").fetchall()}

        for season in seasons:
            if season in already and season != current_season:
                print(f"{season}: already loaded, skipping")
                continue
            if season in already:
                print(f"{season}: current season, reloading...", flush=True)
            else:
                print(f"{season}: downloading...", flush=True)
            df = download_season(season)
            con.execute("BEGIN TRANSACTION")
            try:
                load_raw(con, season, df)
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            print(f"{season}: loaded {df.height:,} plays")

        if _table_exists(con, "plays_raw"):
            build_clean_view(con)
            n_clean = con.execute("SELECT count(*) FROM plays").fetchone()[0]
            print(f"Clean view 'plays' rebuilt: {n_clean:,} plays")
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Load every season of NFL play-by-play "
                    f"({FIRST_PBP_SEASON} through the current one) into DuckDB"
    )
    parser.add_argument("--db", default="gridiq.duckdb",
                        help="database file to write to (default: gridiq.duckdb)")
    args = parser.parse_args()
    ingest(args.db)


if __name__ == "__main__":
    main()
