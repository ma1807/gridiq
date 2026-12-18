from pathlib import Path

import duckdb

DEFAULT_DB_PATH = "gridiq.duckdb"


class DatabaseLockedError(RuntimeError):
    """Another program has the database open in a way that blocks this connection."""


def ensure_database(db_path: str | Path = DEFAULT_DB_PATH) -> bool:
    """Create an empty DuckDB database at db_path if one doesn't exist.

    Returns True if it created the database, False if it already existed.
    Missing parent folders are created too.
    """
    path = Path(db_path)
    if path.exists():
        if not path.is_file():
            raise IsADirectoryError(f"'{path.resolve()}' is a directory, not a database file.")
        return False
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        duckdb.connect(str(path)).close()
    except (OSError, duckdb.IOException) as e:
        raise PermissionError(f"Can't create a database at '{path.resolve()}': {e}") from e
    return True


def get_connection(
    db_path: str | Path = DEFAULT_DB_PATH, read_only: bool = False
) -> duckdb.DuckDBPyConnection:
    """Open a connection to the GridIQ database (writable unless read_only=True).

    Raises FileNotFoundError if the database doesn't exist, rather than letting
    DuckDB create an empty one, and IsADirectoryError if the path is a folder.
    Raises DatabaseLockedError if another program holds a conflicting lock: only
    one program can write at a time, and nothing else can open the file meanwhile.
    """
    path = Path(db_path)
    if not path.exists():
        raise FileNotFoundError(f"No database found at '{path.resolve()}'. Check the path.")
    if not path.is_file():
        raise IsADirectoryError(f"'{path.resolve()}' is a directory, not a database file.")
    try:
        return duckdb.connect(str(path), read_only=read_only)
    except duckdb.IOException as e:
        # DuckDB has no dedicated lock exception; its message says "Could not set lock".
        if "lock" not in str(e).lower():
            raise
        if read_only:
            hint = "It is probably being updated (is ingest running?). Try again in a minute."
        else:
            hint = "Close any other program using it (such as the app) and try again."
        raise DatabaseLockedError(f"Database '{path}' is in use by another program. {hint}") from e


def table_exists(con, name: str) -> bool:
    """Whether a table or view with this name exists."""
    return con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_name = ?", [name]
    ).fetchone()[0] > 0


def ensure_schema(con) -> None:
    """Create the bookkeeping tables if they don't exist yet.

    pbp_unavailable_games lists played games that were absent from nflverse's
    play-by-play the last time their season was downloaded.
    """
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS pbp_unavailable_games (
            game_id    VARCHAR PRIMARY KEY,
            season     INTEGER,
            checked_on DATE
        )
        """
    )


def get_stored_game_ids(con) -> set[str]:
    """Games that have plays stored in plays_raw (empty set if the table doesn't exist yet)."""
    if not table_exists(con, "plays_raw"):
        return set()
    return {row[0] for row in con.execute("SELECT DISTINCT game_id FROM plays_raw").fetchall()}


def get_unavailable_games(con) -> dict:
    """game_id -> date it was last found missing from nflverse's play-by-play."""
    return dict(con.execute("SELECT game_id, checked_on FROM pbp_unavailable_games").fetchall())


def save_season(con, season: int, df, unavailable_game_ids=()) -> None:
    """Write one season of plays into plays_raw, replacing any rows it already has.

    unavailable_game_ids are played games the download didn't include; they replace
    the season's entries in pbp_unavailable_games, dated today.

    Runs as a single transaction: the season is either fully saved or not at all.
    New columns in df are added to plays_raw; columns df lacks are left NULL.
    """
    con.execute("BEGIN TRANSACTION")
    con.register("season_df", df)
    try:
        if not table_exists(con, "plays_raw"):
            con.execute("CREATE TABLE plays_raw AS SELECT * FROM season_df")
        else:
            existing = {row[0] for row in con.execute("DESCRIBE plays_raw").fetchall()}
            for col, col_type, *_ in con.execute("DESCRIBE season_df").fetchall():
                if col not in existing:
                    con.execute(f'ALTER TABLE plays_raw ADD COLUMN "{col}" {col_type}')
            con.execute("DELETE FROM plays_raw WHERE season = ?", [season])
            con.execute("INSERT INTO plays_raw BY NAME SELECT * FROM season_df")

        con.execute("DELETE FROM pbp_unavailable_games WHERE season = ?", [season])
        for game_id in unavailable_game_ids:
            con.execute(
                "INSERT INTO pbp_unavailable_games VALUES (?, ?, current_date)",
                [game_id, season],
            )
        con.execute("COMMIT")
    except BaseException:  # includes Ctrl+C, so an interrupted save is undone too
        con.execute("ROLLBACK")
        raise
    finally:
        con.unregister("season_df")


# Columns exposed by the plays_core view.
CORE_COLUMNS = [
    "season", "week", "game_id", "posteam", "defteam",
    "down", "ydstogo", "yardline_100", "qtr", "wp",
    "pass", "rush", "epa", "success", "cpoe", "xpass", "pass_oe",
    "yards_gained", "drive", "fixed_drive_result",
    "third_down_converted", "third_down_failed",
    "play_type",
]

# Columns the plays view filters on.
PLAYS_FILTER_COLUMNS = ["play_type", "qb_kneel", "qb_spike", "epa"]


def build_views(con) -> list[str]:
    """Create or replace the plays and plays_core views over plays_raw.

    plays: offensive pass and run plays (playoffs included), no kneels or spikes,
    epa not null, every column. plays_core: the same rows limited to CORE_COLUMNS.

    A view whose columns plays_raw doesn't have yet (possible when only early
    seasons are loaded) is skipped. Returns the names of the views built.
    """
    if not table_exists(con, "plays_raw"):
        return []
    columns = {row[0] for row in con.execute("DESCRIBE plays_raw").fetchall()}

    if any(col not in columns for col in PLAYS_FILTER_COLUMNS):
        return []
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
    built = ["plays"]

    if all(col in columns for col in CORE_COLUMNS):
        column_list = ", ".join(f'"{col}"' for col in CORE_COLUMNS)
        con.execute(f"CREATE OR REPLACE VIEW plays_core AS SELECT {column_list} FROM plays")
        built.append("plays_core")
    return built


def missing_columns(con, wanted: list[str]) -> list[str]:
    """Which of the wanted columns plays_raw doesn't have."""
    if not table_exists(con, "plays_raw"):
        return list(wanted)
    columns = {row[0] for row in con.execute("DESCRIBE plays_raw").fetchall()}
    return [col for col in wanted if col not in columns]


def count_rows(con, name: str) -> int:
    """Number of rows in a table or view."""
    return con.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
