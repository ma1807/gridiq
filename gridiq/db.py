from pathlib import Path

import duckdb

DEFAULT_DB_PATH = "gridiq.duckdb"


def get_connection(
    db_path: str | Path = DEFAULT_DB_PATH, read_only: bool = True
) -> duckdb.DuckDBPyConnection:
    """Open a connection to the GridIQ database (read-only unless read_only=False).

    Raises FileNotFoundError if the database doesn't exist, rather than letting
    DuckDB create an empty one.
    """
    path = Path(db_path)
    if not path.exists():
        raise FileNotFoundError(
            f"No database found at '{path.resolve()}'. "
            "Run 'python -m gridiq.ingest' to create it, or check the path."
        )
    if not path.is_file():
        raise IsADirectoryError(f"'{path.resolve()}' is a directory, not a database file.")
    return duckdb.connect(str(path), read_only=read_only)



