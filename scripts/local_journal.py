"""Read an existing local Engine journal without opening a writable fallback."""
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3


@contextmanager
def read_journal(path, *, timeout=5):
    # An unescaped # or ? can change the database name and hide mode=ro.
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    # SQLite's context manager ends the transaction but leaves the file open.
    with closing(sqlite3.connect(uri, uri=True, timeout=timeout)) as db, db:
        yield db
