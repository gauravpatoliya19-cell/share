import sqlite3
from pathlib import Path
from typing import Any

DB_PATH = Path(__file__).resolve().parent / "storage" / "metadata.db"


def get_connection() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30.0)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with get_connection() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS folders (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                file_count INTEGER NOT NULL DEFAULT 0,
                total_size INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                local_path TEXT NOT NULL
            )
            """
        )
        conn.commit()


def create_folder_record(
    folder_id: str,
    name: str,
    file_count: int,
    total_size: int,
    created_at: str,
    local_path: str,
) -> None:
    with get_connection() as conn:
        conn.execute(
            """
            INSERT INTO folders (id, name, file_count, total_size, created_at, local_path)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (folder_id, name, file_count, total_size, created_at, local_path),
        )
        conn.commit()


def increment_folder_stats(folder_id: str, added_files: int, added_bytes: int) -> None:
    with get_connection() as conn:
        conn.execute(
            """
            UPDATE folders
            SET file_count = file_count + ?,
                total_size = total_size + ?
            WHERE id = ?
            """,
            (added_files, added_bytes, folder_id),
        )
        conn.commit()


def list_folders() -> list[dict[str, Any]]:
    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT id, name, file_count, total_size, created_at, local_path
            FROM folders
            ORDER BY created_at DESC
            """
        ).fetchall()
    return [dict(row) for row in rows]


def get_folder(folder_id: str) -> dict[str, Any] | None:
    with get_connection() as conn:
        row = conn.execute(
            """
            SELECT id, name, file_count, total_size, created_at, local_path
            FROM folders
            WHERE id = ?
            """,
            (folder_id,),
        ).fetchone()
    return dict(row) if row else None


def delete_folder_record(folder_id: str) -> bool:
    with get_connection() as conn:
        cursor = conn.execute("DELETE FROM folders WHERE id = ?", (folder_id,))
        conn.commit()
        return cursor.rowcount > 0
