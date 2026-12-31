import time
from dataclasses import dataclass
from typing import Optional
import aiosqlite


@dataclass
class WhitelistEntry:
    id: int
    fluxer_id: str
    fluxer_name: str
    mc_nick: str
    mc_nick_lower: str
    mc_uuid: Optional[str]
    is_primary: bool
    status: str  # active | pending_add | pending_remove
    updated_at: int
    added_by: str
    change_count: int = 0


class WhitelistDB:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._conn: Optional[aiosqlite.Connection] = None

    async def init(self) -> None:
        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL;")
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS whitelist_entries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fluxer_id TEXT NOT NULL,
                fluxer_name TEXT NOT NULL DEFAULT '',
                mc_nick TEXT NOT NULL,
                mc_nick_lower TEXT NOT NULL,
                mc_uuid TEXT,
                is_primary INTEGER NOT NULL DEFAULT 1,
                status TEXT NOT NULL DEFAULT 'active',
                updated_at INTEGER NOT NULL,
                added_by TEXT NOT NULL DEFAULT 'self',
                change_count INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        # Backward-compatible migration for existing databases without change_count
        cur = await self._conn.execute("PRAGMA table_info(whitelist_entries)")
        columns = {row["name"] for row in await cur.fetchall()}
        if "change_count" not in columns:
            await self._conn.execute(
                "ALTER TABLE whitelist_entries ADD COLUMN change_count INTEGER NOT NULL DEFAULT 0"
            )
        await self._conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_unique_active_nick
            ON whitelist_entries(mc_nick_lower)
            WHERE status != 'pending_remove'
            """
        )
        await self._conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_unique_primary_user
            ON whitelist_entries(fluxer_id)
            WHERE is_primary = 1 AND status != 'pending_remove'
            """
        )
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn:
            await self._conn.close()

    @staticmethod
    def _row_to_entry(row: aiosqlite.Row) -> WhitelistEntry:
        return WhitelistEntry(
            id=row["id"],
            fluxer_id=row["fluxer_id"],
            fluxer_name=row["fluxer_name"],
            mc_nick=row["mc_nick"],
            mc_nick_lower=row["mc_nick_lower"],
            mc_uuid=row["mc_uuid"],
            is_primary=bool(row["is_primary"]),
            status=row["status"],
            updated_at=row["updated_at"],
            added_by=row["added_by"],
            change_count=row["change_count"],
        )

    async def get_by_nick(self, mc_nick: str) -> Optional[WhitelistEntry]:
        cur = await self._conn.execute(
            """
            SELECT * FROM whitelist_entries
            WHERE mc_nick_lower = ? AND status != 'pending_remove'
            LIMIT 1
            """,
            (mc_nick.lower(),),
        )
        row = await cur.fetchone()
        return self._row_to_entry(row) if row else None

    async def get_user_entries(self, fluxer_id: str, include_pending_remove: bool = False) -> list[WhitelistEntry]:
        if include_pending_remove:
            sql = "SELECT * FROM whitelist_entries WHERE fluxer_id = ? ORDER BY is_primary DESC, id ASC"
        else:
            sql = """
                SELECT * FROM whitelist_entries
                WHERE fluxer_id = ? AND status != 'pending_remove'
                ORDER BY is_primary DESC, id ASC
            """
        cur = await self._conn.execute(sql, (fluxer_id,))
        rows = await cur.fetchall()
        return [self._row_to_entry(r) for r in rows]

    async def get_user_primary(self, fluxer_id: str) -> Optional[WhitelistEntry]:
        cur = await self._conn.execute(
            """
            SELECT * FROM whitelist_entries
            WHERE fluxer_id = ? AND is_primary = 1 AND status != 'pending_remove'
            LIMIT 1
            """,
            (fluxer_id,),
        )
        row = await cur.fetchone()
        return self._row_to_entry(row) if row else None

    async def get_all_entries(self, include_pending_remove: bool = True) -> list[WhitelistEntry]:
        if include_pending_remove:
            sql = "SELECT * FROM whitelist_entries ORDER BY fluxer_id ASC, is_primary DESC, id ASC"
        else:
            sql = """
                SELECT * FROM whitelist_entries
                WHERE status != 'pending_remove'
                ORDER BY fluxer_id ASC, is_primary DESC, id ASC
            """
        cur = await self._conn.execute(sql)
        rows = await cur.fetchall()
        return [self._row_to_entry(r) for r in rows]

    async def get_pending_entries(self) -> list[WhitelistEntry]:
        # Process removals before additions
        cur = await self._conn.execute(
            """
            SELECT * FROM whitelist_entries
            WHERE status IN ('pending_remove', 'pending_add')
            ORDER BY CASE status WHEN 'pending_remove' THEN 0 ELSE 1 END, id ASC
            """
        )
        rows = await cur.fetchall()
        return [self._row_to_entry(r) for r in rows]

    async def get_active_fluxer_ids(self) -> list[str]:
        cur = await self._conn.execute(
            """
            SELECT DISTINCT fluxer_id FROM whitelist_entries
            WHERE status != 'pending_remove'
            """
        )
        rows = await cur.fetchall()
        return [r["fluxer_id"] for r in rows]

    async def add_entry(
        self,
        fluxer_id: str,
        fluxer_name: str,
        mc_nick: str,
        mc_uuid: Optional[str],
        is_primary: bool,
        status: str,
        added_by: str,
        change_count: int = 0,
    ) -> WhitelistEntry:
        now = int(time.time())
        cur = await self._conn.execute(
            """
            INSERT INTO whitelist_entries
                (fluxer_id, fluxer_name, mc_nick, mc_nick_lower, mc_uuid, is_primary, status, updated_at, added_by, change_count)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                fluxer_id,
                fluxer_name,
                mc_nick,
                mc_nick.lower(),
                mc_uuid,
                1 if is_primary else 0,
                status,
                now,
                added_by,
                change_count,
            ),
        )
        await self._conn.commit()
        cur2 = await self._conn.execute("SELECT * FROM whitelist_entries WHERE id = ?", (cur.lastrowid,))
        return self._row_to_entry(await cur2.fetchone())

    async def update_status(self, entry_id: int, status: str) -> None:
        await self._conn.execute(
            "UPDATE whitelist_entries SET status = ? WHERE id = ?",
            (status, entry_id),
        )
        await self._conn.commit()

    async def mark_pending_remove(self, entry_id: int) -> None:
        # Clear is_primary so the user can immediately bind a new primary account
        await self._conn.execute(
            "UPDATE whitelist_entries SET status = 'pending_remove', is_primary = 0 WHERE id = ?",
            (entry_id,),
        )
        await self._conn.commit()

    async def update_fluxer_name(self, fluxer_id: str, fluxer_name: str) -> None:
        if not fluxer_name:
            return
        await self._conn.execute(
            "UPDATE whitelist_entries SET fluxer_name = ? WHERE fluxer_id = ?",
            (fluxer_name, fluxer_id),
        )
        await self._conn.commit()

    async def delete_entry(self, entry_id: int) -> None:
        await self._conn.execute("DELETE FROM whitelist_entries WHERE id = ?", (entry_id,))
        await self._conn.commit()
