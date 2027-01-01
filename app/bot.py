import asyncio
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

import aiohttp
import websockets

from app.db import WhitelistDB
from app.rcon import AsyncRCONClient, RCONAuthError, RCONError, RCONUnavailableError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("fluxer-mc-wl")

MC_NICK_RE = re.compile(r"^[a-zA-Z0-9_]{3,16}$")
MENTION_RE = re.compile(r"^<@!?(\d+)>$")


def _env_bool(name: str, default: bool = False) -> bool:
    val = os.getenv(name)
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "on")


@dataclass
class Config:
    api_url: str
    gateway_url: str
    bot_token: str
    guild_id: str
    whitelist_channel_id: str
    admin_channel_id: str
    required_role_id: str
    admin_ids: set[str]
    prefix: str
    status_delete_delay: int
    error_delete_delay: int
    cooldown_hours: float
    first_change_grace_minutes: float
    auto_revoke_enabled: bool
    rcon_retry_interval: int
    role_sync_interval: int
    mc_rcon_host: str
    mc_rcon_port: int
    mc_rcon_password: str
    mc_online_mode: bool
    kick_reason: str
    db_path: str

    @classmethod
    def from_env(cls) -> "Config":
        raw_admins = os.getenv("ADMIN_IDS", "")
        admin_ids = {x.strip() for x in raw_admins.split(",") if x.strip()}
        return cls(
            api_url=os.getenv("FLUXER_API_URL", "https://api.fluxer.app/v1").rstrip("/"),
            gateway_url=os.getenv("FLUXER_GATEWAY_URL", "").strip(),
            bot_token=os.environ["FLUXER_BOT_TOKEN"].strip(),
            guild_id=os.environ["GUILD_ID"].strip(),
            whitelist_channel_id=os.environ["WHITELIST_CHANNEL_ID"].strip(),
            admin_channel_id=os.environ["ADMIN_CHANNEL_ID"].strip(),
            required_role_id=os.getenv("REQUIRED_ROLE_ID", "").strip(),
            admin_ids=admin_ids,
            prefix=os.getenv("BOT_PREFIX", "$"),
            status_delete_delay=int(os.getenv("STATUS_DELETE_DELAY", "15")),
            error_delete_delay=int(os.getenv("ERROR_DELETE_DELAY", "15")),
            cooldown_hours=float(os.getenv("CHANGE_COOLDOWN_HOURS", "24")),
            first_change_grace_minutes=float(os.getenv("FIRST_CHANGE_GRACE_MINUTES", "15")),
            auto_revoke_enabled=_env_bool("AUTO_REVOKE_ENABLED", True),
            rcon_retry_interval=int(os.getenv("RCON_RETRY_INTERVAL", "60")),
            role_sync_interval=int(os.getenv("ROLE_SYNC_INTERVAL", "300")),
            mc_rcon_host=os.environ["MC_RCON_HOST"].strip(),
            mc_rcon_port=int(os.getenv("MC_RCON_PORT", "25575")),
            mc_rcon_password=os.environ["MC_RCON_PASSWORD"],
            mc_online_mode=_env_bool("MC_ONLINE_MODE", False),
            kick_reason=os.getenv("KICK_REASON", "Your nickname was changed or removed from the whitelist"),
            db_path=os.getenv("DB_PATH", "/data/whitelist.db"),
        )


class FluxerWhitelistBot:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.db = WhitelistDB(cfg.db_path)
        self.rcon = AsyncRCONClient(cfg.mc_rcon_host, cfg.mc_rcon_port, cfg.mc_rcon_password)
        self.http: Optional[aiohttp.ClientSession] = None
        self.bot_user_id: Optional[str] = None
        self._seq: Optional[int] = None
        self._session_id: Optional[str] = None
        self._bg_tasks: list[asyncio.Task] = []
        self._rcon_auth_alerted: bool = False
        self._started_at: float = time.time()
        self._gateway_connected: bool = False
        self._gateway_connected_at: Optional[float] = None
        self._last_event_name: Optional[str] = None
        self._last_event_at: Optional[float] = None

    # ---------------- Fluxer REST API ----------------

    async def api_request(
        self, method: str, path: str, json_body: Optional[dict[str, Any]] = None
    ) -> tuple[int, Any]:
        url = f"{self.cfg.api_url}{path}"
        headers = {
            "Authorization": f"Bot {self.cfg.bot_token}",
            "User-Agent": "fluxer-mc-whitelist/1.0",
        }
        for _ in range(3):
            async with self.http.request(method, url, headers=headers, json=json_body) as resp:
                if resp.status == 429:
                    data = await resp.json(content_type=None)
                    retry_after = float(data.get("retry_after", 1.5))
                    await asyncio.sleep(retry_after + 0.1)
                    continue
                if resp.status == 204:
                    return 204, None
                try:
                    payload = await resp.json(content_type=None)
                except Exception:
                    payload = await resp.text()
                return resp.status, payload
        return 429, {"message": "Rate limited"}

    async def send_message(self, channel_id: str, content: str) -> Optional[str]:
        status, data = await self.api_request(
            "POST", f"/channels/{channel_id}/messages", {"content": content}
        )
        if status in (200, 201) and isinstance(data, dict):
            return data.get("id")
        log.warning("Failed to send message to %s (%s): %s", channel_id, status, data)
        return None

    async def delete_message(self, channel_id: str, message_id: str) -> None:
        status, data = await self.api_request(
            "DELETE", f"/channels/{channel_id}/messages/{message_id}"
        )
        if status not in (200, 204, 404):
            log.warning("Failed to delete message %s/%s (%s): %s", channel_id, message_id, status, data)

    async def send_temp_message(self, channel_id: str, content: str, delay: int) -> None:
        msg_id = await self.send_message(channel_id, content)
        if msg_id and delay > 0:
            async def _later():
                await asyncio.sleep(delay)
                await self.delete_message(channel_id, msg_id)

            asyncio.create_task(_later())

    async def log_admin(self, text: str) -> None:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        await self.send_message(self.cfg.admin_channel_id, f"`[{ts}]` {text}")

    async def get_guild_member(self, user_id: str) -> tuple[str, Optional[dict[str, Any]]]:
        """Return ('ok', member) | ('not_found', None) | ('error', None)."""
        status, data = await self.api_request("GET", f"/guilds/{self.cfg.guild_id}/members/{user_id}")
        if status == 200 and isinstance(data, dict):
            return "ok", data
        if status == 404:
            return "not_found", None
        log.warning("GET member %s failed (%s): %s", user_id, status, data)
        return "error", None

    @staticmethod
    def _extract_member_name(member: Optional[dict[str, Any]], fallback: str = "") -> str:
        if not member:
            return fallback
        user = member.get("user") or {}
        return (
            member.get("nick")
            or user.get("global_name")
            or user.get("username")
            or fallback
        )

    async def user_has_access(self, user_id: str, msg_member: Optional[dict[str, Any]] = None) -> bool:
        if user_id in self.cfg.admin_ids:
            return True
        if not self.cfg.required_role_id:
            return True
        if msg_member and isinstance(msg_member.get("roles"), list):
            return self.cfg.required_role_id in [str(r) for r in msg_member["roles"]]
        state, member = await self.get_guild_member(user_id)
        if state != "ok" or not member:
            return False
        return self.cfg.required_role_id in [str(r) for r in member.get("roles", [])]

    # ---------------- Mojang & Minecraft RCON ----------------

    async def validate_mc_nick(self, raw_nick: str) -> tuple[bool, str, Optional[str]]:
        """Return (ok, normalized_nick_or_error, uuid_or_none)."""
        if not MC_NICK_RE.match(raw_nick):
            return False, "Неверный формат ника. Разрешены латинские буквы, цифры и `_` (от 3 до 16 символов).", None

        if not self.cfg.mc_online_mode:
            return True, raw_nick, None

        url = f"https://api.mojang.com/users/profiles/minecraft/{raw_nick}"
        try:
            async with self.http.get(url, timeout=aiohttp.ClientTimeout(total=8)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return True, data["name"], data.get("id")
                if resp.status in (204, 404):
                    return False, "Лицензионный аккаунт Minecraft с таким ником не найден в Mojang.", None
                log.warning("Mojang API returned %s for %s", resp.status, raw_nick)
                return False, "Не удалось проверить ник в Mojang API. Попробуй чуть позже.", None
        except Exception as exc:
            log.warning("Mojang API request error: %s", exc)
            return False, "Сервис проверки лицензии Mojang временно недоступен. Попробуй позже.", None

    async def _notify_rcon_auth_error(self, context: str, exc: Exception) -> None:
        log.error("RCON auth failed during %s: %s", context, exc)
        if not self._rcon_auth_alerted and self.http is not None:
            self._rcon_auth_alerted = True
            await self.log_admin(
                f"**RCON AUTH ERROR** ({context}): неверный пароль RCON (`{self.cfg.mc_rcon_host}:{self.cfg.mc_rcon_port}`). "
                "Проверьте `MC_RCON_PASSWORD` и `rcon.password` в `server.properties`. "
                "Повторные уведомления подавлены до успешного подключения."
            )

    async def check_rcon_on_startup(self) -> None:
        log.info(
            "Checking Minecraft RCON connectivity at %s:%s (online_mode=%s)...",
            self.cfg.mc_rcon_host,
            self.cfg.mc_rcon_port,
            self.cfg.mc_online_mode,
        )
        try:
            resp = await self.rcon.execute("list")
            self._rcon_auth_alerted = False
            log.info(
                "RCON startup check succeeded (%s:%s): %s",
                self.cfg.mc_rcon_host,
                self.cfg.mc_rcon_port,
                resp or "<empty response>",
            )
        except RCONAuthError as exc:
            await self._notify_rcon_auth_error("startup check", exc)
        except RCONUnavailableError as exc:
            log.error(
                "RCON startup check FAILED (unavailable): %s. Verify Minecraft is running, enable-rcon=true, port %s is reachable from this container, and MC_RCON_HOST=%s is correct.",
                exc,
                self.cfg.mc_rcon_port,
                self.cfg.mc_rcon_host,
            )
        except RCONError as exc:
            log.error("RCON startup check FAILED: %s", exc)

    async def rcon_add(self, mc_nick: str) -> tuple[bool, str]:
        """Return (online_success, response_or_error). Raises RCONError on logical rejection."""
        try:
            resp = await self.rcon.execute(f"whitelist add {mc_nick}")
            self._rcon_auth_alerted = False
            lower = resp.lower()
            if "does not exist" in lower or "not found" in lower:
                raise RCONError(f"Сервер Minecraft отклонил ник: {resp}")
            return True, resp
        except RCONUnavailableError as exc:
            log.warning("RCON 'whitelist add %s' queued as pending (%s)", mc_nick, exc)
            return False, "offline"
        except RCONAuthError as exc:
            await self._notify_rcon_auth_error(f"whitelist add {mc_nick}", exc)
            return False, "auth_error"

    async def rcon_remove_and_kick(self, mc_nick: str) -> bool:
        try:
            await self.rcon.execute_many(
                [
                    f"whitelist remove {mc_nick}",
                    f"kick {mc_nick} {self.cfg.kick_reason}",
                ]
            )
            self._rcon_auth_alerted = False
            return True
        except RCONUnavailableError as exc:
            log.warning("RCON 'whitelist remove/kick %s' queued as pending (%s)", mc_nick, exc)
            return False
        except RCONAuthError as exc:
            await self._notify_rcon_auth_error(f"whitelist remove/kick {mc_nick}", exc)
            return False

    # ---------------- Commands ----------------

    @staticmethod
    def _parse_user_id(token: str) -> Optional[str]:
        m = MENTION_RE.match(token)
        if m:
            return m.group(1)
        if token.isdigit():
            return token
        return None

    async def handle_message(self, data: dict[str, Any]) -> None:
        author = data.get("author") or {}
        if author.get("bot") or str(author.get("id")) == str(self.bot_user_id):
            return

        content = (data.get("content") or "").strip()
        if not content.startswith(self.cfg.prefix):
            return

        channel_id = str(data.get("channel_id", ""))
        message_id = str(data.get("id", ""))
        author_id = str(author.get("id", ""))
        author_name = author.get("global_name") or author.get("username") or author_id

        # Handle commands only in the configured target channels
        if channel_id not in (self.cfg.whitelist_channel_id, self.cfg.admin_channel_id):
            return

        parts = content[len(self.cfg.prefix):].strip().split()
        if not parts:
            return

        cmd = parts[0].lower()
        args = parts[1:]

        # Always delete the original command message in the public whitelist channel
        if channel_id == self.cfg.whitelist_channel_id and message_id:
            await self.delete_message(channel_id, message_id)

        await self.db.update_fluxer_name(author_id, author_name)

        if cmd == "wl":
            await self.cmd_user_wl(channel_id, author_id, author_name, data.get("member"), args)
        elif cmd in ("mywl", "status"):
            await self.cmd_user_status(channel_id, author_id, data.get("member"))
        elif cmd == "w":
            await self.cmd_admin_add(channel_id, author_id, args)
        elif cmd == "wdel":
            await self.cmd_admin_del(channel_id, author_id, args)
        elif cmd == "wlist":
            await self.cmd_admin_list(channel_id, author_id)
        elif cmd == "wsync":
            await self.cmd_admin_sync(channel_id, author_id)
        elif cmd == "whealth":
            await self.cmd_admin_health(channel_id, author_id)
        elif cmd == "whelp":
            await self.cmd_help(channel_id, author_id)

    async def cmd_help(self, channel_id: str, author_id: str) -> None:
        p = self.cfg.prefix
        lines = [
            f"**Команды WhiteList (префикс `{p}`):**",
            f"• `{p}wl <ник>` — добавить или изменить свой основной Minecraft-никнейм",
            f"• `{p}mywl` — посмотреть свои привязанные аккаунты (сообщение удалится через {self.cfg.status_delete_delay}с)",
        ]
        if author_id in self.cfg.admin_ids and channel_id == self.cfg.admin_channel_id:
            lines.extend([
                "",
                "**Команды администратора:**",
                f"• `{p}w @user <ник>` — привязать аккаунт (первый станет основным, следующие — доп.)",
                f"• `{p}wdel <ник | @user>` — удалить конкретный ник или все аккаунты пользователя",
                f"• `{p}wlist` — вывести таблицу всех пользователей (всегда в админ-канал)",
                f"• `{p}wsync` — принудительно синхронизировать БД с Minecraft и проверить роли",
                f"• `{p}whealth` — статус RCON, Fluxer Gateway/REST, БД и очереди pending",
            ])
        if channel_id == self.cfg.whitelist_channel_id:
            await self.send_temp_message(channel_id, "\n".join(lines), self.cfg.status_delete_delay)
        else:
            await self.send_message(channel_id, "\n".join(lines))

    async def cmd_user_wl(
        self,
        channel_id: str,
        author_id: str,
        author_name: str,
        msg_member: Optional[dict[str, Any]],
        args: list[str],
    ) -> None:
        if not await self.user_has_access(author_id, msg_member):
            await self.send_temp_message(
                channel_id,
                f"<@{author_id}> У тебя нет необходимой роли для добавления в WhiteList.",
                self.cfg.error_delete_delay,
            )
            return

        if len(args) != 1:
            await self.send_temp_message(
                channel_id,
                f"<@{author_id}> Использование: `{self.cfg.prefix}wl <никнейм>`",
                self.cfg.error_delete_delay,
            )
            return

        ok, nick_or_err, mc_uuid = await self.validate_mc_nick(args[0])
        if not ok:
            await self.send_temp_message(
                channel_id, f"<@{author_id}> {nick_or_err}", self.cfg.error_delete_delay
            )
            return
        new_nick = nick_or_err

        # Reject if the nickname is already bound to another user or already linked to this user
        existing_nick = await self.db.get_by_nick(new_nick)
        if existing_nick:
            if existing_nick.fluxer_id != author_id:
                await self.send_temp_message(
                    channel_id,
                    f"<@{author_id}> Этот никнейм уже привязан к другому пользователю.",
                    self.cfg.error_delete_delay,
                )
                return
            if existing_nick.is_primary:
                await self.send_temp_message(
                    channel_id,
                    f"<@{author_id}> Этот аккаунт уже указан как твой основной.",
                    self.cfg.error_delete_delay,
                )
                return
            await self.send_temp_message(
                channel_id,
                f"<@{author_id}> Этот аккаунт уже привязан к тебе как дополнительный.",
                self.cfg.error_delete_delay,
            )
            return

        primary = await self.db.get_user_primary(author_id)

        # ---- Case 1: First-time registration of the primary account ----
        if primary is None:
            try:
                online_ok, _ = await self.rcon_add(new_nick)
            except RCONError as exc:
                await self.send_temp_message(
                    channel_id, f"<@{author_id}> Ошибка: {exc}", self.cfg.error_delete_delay
                )
                return

            status = "active" if online_ok else "pending_add"
            await self.db.add_entry(
                fluxer_id=author_id,
                fluxer_name=author_name,
                mc_nick=new_nick,
                mc_uuid=mc_uuid,
                is_primary=True,
                status=status,
                added_by="self",
                change_count=0,
            )

            grace_hint = ""
            if self.cfg.first_change_grace_minutes > 0:
                grace_hint = (
                    f" Если ошибся в нике, есть 1 быстрое исправление в течение "
                    f"{self.cfg.first_change_grace_minutes:g} мин."
                )

            if online_ok:
                await self.send_message(
                    channel_id, f"<@{author_id}> Аккаунт успешно добавлен в WhiteList.{grace_hint}"
                )
                await self.log_admin(
                    f"**ADD** <@{author_id}> (`{author_name}`) -> `{new_nick}` (primary, active)"
                )
            else:
                await self.send_message(
                    channel_id,
                    f"<@{author_id}> Заявка принята — аккаунт будет добавлен в WhiteList, как только сервер включится.{grace_hint}",
                )
                await self.log_admin(
                    f"**ADD [PENDING]** <@{author_id}> (`{author_name}`) -> `{new_nick}` (сервер offline)"
                )
            return

        # ---- Case 2: Changing the primary account ----
        # Allow one instant free typo correction within FIRST_CHANGE_GRACE_MINUTES after first registration
        elapsed = time.time() - primary.updated_at
        grace_window_sec = self.cfg.first_change_grace_minutes * 60
        is_grace_fix = (
            self.cfg.first_change_grace_minutes > 0
            and primary.change_count == 0
            and elapsed <= grace_window_sec
        )

        if not is_grace_fix and self.cfg.cooldown_hours > 0 and author_id not in self.cfg.admin_ids:
            cooldown_sec = self.cfg.cooldown_hours * 3600
            if elapsed < cooldown_sec:
                left_min = int((cooldown_sec - elapsed) // 60) + 1
                hours, mins = divmod(left_min, 60)
                left_str = f"{hours}ч {mins}м" if hours else f"{mins}м"
                await self.send_temp_message(
                    channel_id,
                    f"<@{author_id}> Сменять основной никнейм можно раз в {self.cfg.cooldown_hours:g} ч. Осталось: {left_str}.",
                    self.cfg.error_delete_delay,
                )
                return

        old_nick = primary.mc_nick
        next_change_count = primary.change_count + 1
        grace_tag = " [GRACE FIX]" if is_grace_fix else ""

        # If the old nickname was never applied on the server (pending_add), just delete it from SQLite
        if primary.status == "pending_add":
            await self.db.delete_entry(primary.id)
            try:
                online_ok, _ = await self.rcon_add(new_nick)
            except RCONError as exc:
                await self.send_temp_message(
                    channel_id, f"<@{author_id}> Ошибка: {exc}", self.cfg.error_delete_delay
                )
                return
            status = "active" if online_ok else "pending_add"
            await self.db.add_entry(
                fluxer_id=author_id,
                fluxer_name=author_name,
                mc_nick=new_nick,
                mc_uuid=mc_uuid,
                is_primary=True,
                status=status,
                added_by="self",
                change_count=next_change_count,
            )
            msg = (
                f"<@{author_id}> Основной аккаунт успешно изменен."
                if online_ok
                else f"<@{author_id}> Основной аккаунт изменен и будет добавлен, когда сервер Minecraft включится."
            )
            await self.send_message(channel_id, msg)
            await self.log_admin(
                f"**CHANGE{grace_tag}** <@{author_id}> (`{author_name}`): `{old_nick}` (pending) -> `{new_nick}` ({status})"
            )
            return

        # Old nickname was active — remove + kick it, then add the new one
        removed_now = await self.rcon_remove_and_kick(old_nick)
        if removed_now:
            await self.db.delete_entry(primary.id)
        else:
            await self.db.mark_pending_remove(primary.id)

        try:
            added_now, _ = await self.rcon_add(new_nick)
        except RCONError as exc:
            # Do not roll back the removal; notify the admin channel
            await self.send_temp_message(
                channel_id, f"<@{author_id}> Ошибка добавления нового ника: {exc}", self.cfg.error_delete_delay
            )
            await self.log_admin(
                f"**CHANGE ERROR** <@{author_id}>: старый `{old_nick}` снят, но `{new_nick}` отклонен ({exc})"
            )
            return

        new_status = "active" if added_now else "pending_add"
        await self.db.add_entry(
            fluxer_id=author_id,
            fluxer_name=author_name,
            mc_nick=new_nick,
            mc_uuid=mc_uuid,
            is_primary=True,
            status=new_status,
            added_by="self",
            change_count=next_change_count,
        )

        if removed_now and added_now:
            await self.send_message(channel_id, f"<@{author_id}> Основной аккаунт успешно изменен.")
            await self.log_admin(
                f"**CHANGE{grace_tag}** <@{author_id}> (`{author_name}`): `{old_nick}` -> `{new_nick}` (active)"
            )
        else:
            await self.send_message(
                channel_id,
                f"<@{author_id}> Изменение принято — аккаунт будет обновлен, как только сервер Minecraft включится.",
            )
            await self.log_admin(
                f"**CHANGE{grace_tag} [PENDING]** <@{author_id}> (`{author_name}`): `{old_nick}` -> `{new_nick}`"
            )

    async def cmd_user_status(
        self, channel_id: str, author_id: str, msg_member: Optional[dict[str, Any]]
    ) -> None:
        if not await self.user_has_access(author_id, msg_member):
            await self.send_temp_message(
                channel_id,
                f"<@{author_id}> У тебя нет необходимой роли.",
                self.cfg.error_delete_delay,
            )
            return

        entries = await self.db.get_user_entries(author_id)
        if not entries:
            await self.send_temp_message(
                channel_id,
                f"<@{author_id}> У тебя пока нет привязанных аккаунтов. Используй `{self.cfg.prefix}wl <ник>`.",
                self.cfg.status_delete_delay,
            )
            return

        status_map = {"active": "активен", "pending_add": "ожидает включения сервера"}
        lines = [f"<@{author_id}> **Твои аккаунты в WhiteList:**"]
        for e in entries:
            kind = "основной" if e.is_primary else "доп. (админ)"
            st = status_map.get(e.status, e.status)
            lines.append(f"• `{e.mc_nick}` — {kind}, {st}")
        lines.append(f"_(Сообщение удалится через {self.cfg.status_delete_delay} сек)_")

        await self.send_temp_message(channel_id, "\n".join(lines), self.cfg.status_delete_delay)

    async def cmd_admin_add(self, channel_id: str, author_id: str, args: list[str]) -> None:
        if author_id not in self.cfg.admin_ids:
            await self.send_temp_message(
                channel_id, f"<@{author_id}> Команда доступна только администраторам.", self.cfg.error_delete_delay
            )
            return

        if len(args) != 2:
            await self.send_temp_message(
                channel_id,
                f"Использование: `{self.cfg.prefix}w <@user | user_id> <minecraft_nick>`",
                self.cfg.error_delete_delay,
            )
            return

        target_id = self._parse_user_id(args[0])
        if not target_id:
            await self.send_temp_message(
                channel_id, "Укажи корректное упоминание `@user` или числовой Fluxer ID.", self.cfg.error_delete_delay
            )
            return

        ok, nick_or_err, mc_uuid = await self.validate_mc_nick(args[1])
        if not ok:
            await self.send_temp_message(channel_id, nick_or_err, self.cfg.error_delete_delay)
            return
        new_nick = nick_or_err

        existing = await self.db.get_by_nick(new_nick)
        if existing:
            await self.send_temp_message(
                channel_id,
                f"Ник уже занят пользователем <@{existing.fluxer_id}>.",
                self.cfg.error_delete_delay,
            )
            return

        _, member = await self.get_guild_member(target_id)
        target_name = self._extract_member_name(member, target_id)

        # Promote to primary if the user has no primary account yet; otherwise add as extra
        has_primary = await self.db.get_user_primary(target_id) is not None
        is_primary = not has_primary

        try:
            online_ok, _ = await self.rcon_add(new_nick)
        except RCONError as exc:
            await self.send_temp_message(channel_id, f"Ошибка RCON: {exc}", self.cfg.error_delete_delay)
            return

        status = "active" if online_ok else "pending_add"
        await self.db.add_entry(
            fluxer_id=target_id,
            fluxer_name=target_name,
            mc_nick=new_nick,
            mc_uuid=mc_uuid,
            is_primary=is_primary,
            status=status,
            added_by=f"admin:{author_id}",
            change_count=0,
        )

        kind_ru = "основной" if is_primary else "дополнительный"
        if channel_id == self.cfg.whitelist_channel_id:
            # Never expose the Minecraft nickname in the public channel
            pub_text = (
                f"<@{target_id}> Администратор добавил {kind_ru} аккаунт в WhiteList."
                if online_ok
                else f"<@{target_id}> Администратор добавил {kind_ru} аккаунт (применится при включении сервера)."
            )
            await self.send_message(channel_id, pub_text)
        else:
            await self.send_message(
                channel_id,
                f"Добавлен {kind_ru} аккаунт `{new_nick}` для <@{target_id}> (`{status}`).",
            )

        await self.log_admin(
            f"**ADMIN ADD** <@{author_id}> привязал `{new_nick}` ({kind_ru}, {status}) -> <@{target_id}> (`{target_name}`)"
        )

    async def cmd_admin_del(self, channel_id: str, author_id: str, args: list[str]) -> None:
        if author_id not in self.cfg.admin_ids:
            await self.send_temp_message(
                channel_id, f"<@{author_id}> Команда доступна только администраторам.", self.cfg.error_delete_delay
            )
            return

        if len(args) != 1:
            await self.send_temp_message(
                channel_id,
                f"Использование: `{self.cfg.prefix}wdel <minecraft_nick | @user | user_id>`",
                self.cfg.error_delete_delay,
            )
            return

        target_id = self._parse_user_id(args[0])
        if target_id:
            removed, pending = await self.revoke_user_accounts(target_id, reason=f"удалено админом <@{author_id}>")
            if not removed and not pending:
                msg = f"У пользователя <@{target_id}> нет аккаунтов в WhiteList."
            else:
                msg = f"Аккаунты <@{target_id}> сняты: удалено сразу {len(removed)}, в очереди {len(pending)}."
            if channel_id == self.cfg.whitelist_channel_id:
                await self.send_temp_message(channel_id, msg, self.cfg.status_delete_delay)
            else:
                await self.send_message(channel_id, msg)
            return

        entry = await self.db.get_by_nick(args[0])
        if not entry:
            await self.send_temp_message(
                channel_id, "Такой никнейм не найден в базе WhiteList.", self.cfg.error_delete_delay
            )
            return

        if entry.status == "pending_add":
            await self.db.delete_entry(entry.id)
            done_now = True
        else:
            done_now = await self.rcon_remove_and_kick(entry.mc_nick)
            if done_now:
                await self.db.delete_entry(entry.id)
            else:
                await self.db.mark_pending_remove(entry.id)

        state_txt = "удален из WhiteList" if done_now else "поставлен в очередь на удаление (сервер offline)"
        if channel_id == self.cfg.whitelist_channel_id:
            await self.send_temp_message(
                channel_id, f"Аккаунт пользователя <@{entry.fluxer_id}> {state_txt}.", self.cfg.status_delete_delay
            )
        else:
            await self.send_message(
                channel_id, f"Аккаунт `{entry.mc_nick}` (<@{entry.fluxer_id}>) {state_txt}."
            )
        await self.log_admin(
            f"**ADMIN DEL** <@{author_id}> удалил `{entry.mc_nick}` у <@{entry.fluxer_id}> ({state_txt})"
        )

    async def cmd_admin_list(self, channel_id: str, author_id: str) -> None:
        if author_id not in self.cfg.admin_ids:
            await self.send_temp_message(
                channel_id, f"<@{author_id}> Команда доступна только администраторам.", self.cfg.error_delete_delay
            )
            return

        entries = await self.db.get_all_entries(include_pending_remove=True)
        if not entries:
            await self.send_message(self.cfg.admin_channel_id, "Таблица WhiteList пуста.")
            return

        header = f"{'Fluxer ID':<20} | {'User':<16} | {'MC Nick':<16} | {'Тип':<7} | {'Статус':<14}"
        sep = "-" * len(header)
        rows = [header, sep]
        for e in entries:
            uname = (e.fluxer_name or "-")[:16]
            kind = "primary" if e.is_primary else "extra"
            rows.append(f"{e.fluxer_id:<20} | {uname:<16} | {e.mc_nick:<16} | {kind:<7} | {e.status:<14}")

        # Split output into chunks to stay within the 2000-character message limit
        chunks: list[str] = []
        current: list[str] = []
        cur_len = 0
        for line in rows:
            if cur_len + len(line) + 1 > 1850 and current:
                chunks.append("```text\n" + "\n".join(current) + "\n```")
                current = [header, sep, line]
                cur_len = len(header) + len(sep) + len(line) + 3
            else:
                current.append(line)
                cur_len += len(line) + 1
        if current:
            chunks.append("```text\n" + "\n".join(current) + "\n```")

        await self.send_message(self.cfg.admin_channel_id, f"**Текущий WhiteList ({len(entries)} записей):**")
        for ch in chunks:
            await self.send_message(self.cfg.admin_channel_id, ch)

        if channel_id != self.cfg.admin_channel_id:
            await self.send_temp_message(
                channel_id, "Таблица отправлена в админ-канал.", self.cfg.status_delete_delay
            )

    async def cmd_admin_sync(self, channel_id: str, author_id: str) -> None:
        if author_id not in self.cfg.admin_ids:
            await self.send_temp_message(
                channel_id, f"<@{author_id}> Команда доступна только администраторам.", self.cfg.error_delete_delay
            )
            return

        if self.cfg.auto_revoke_enabled:
            await self.sync_roles_once()

        entries = await self.db.get_all_entries(include_pending_remove=True)
        # Process pending_remove entries first, then active and pending_add
        removals = [e for e in entries if e.status == "pending_remove"]
        additions = [e for e in entries if e.status in ("active", "pending_add")]

        removed_cnt = 0
        added_cnt = 0
        errors = 0

        for e in removals:
            if await self.rcon_remove_and_kick(e.mc_nick):
                await self.db.delete_entry(e.id)
                removed_cnt += 1
            else:
                errors += 1
                break

        if errors == 0:
            for e in additions:
                try:
                    ok, _ = await self.rcon_add(e.mc_nick)
                    if ok:
                        if e.status != "active":
                            await self.db.update_status(e.id, "active")
                        added_cnt += 1
                    else:
                        errors += 1
                        break
                except RCONError as exc:
                    log.warning("wsync error for %s: %s", e.mc_nick, exc)
                    errors += 1

        report = (
            f"**WSYNC** (<@{author_id}>): подтверждено/добавлено `{added_cnt}`, "
            f"удалено `{removed_cnt}`, ошибок/offline `{errors}`."
        )
        await self.log_admin(report)
        if channel_id != self.cfg.admin_channel_id:
            await self.send_temp_message(channel_id, "Синхронизация выполнена (подробности в админ-канале).", 10)

    @staticmethod
    def _format_duration(seconds: float) -> str:
        total = max(0, int(seconds))
        days, rem = divmod(total, 86400)
        hours, rem = divmod(rem, 3600)
        mins, secs = divmod(rem, 60)
        parts: list[str] = []
        if days:
            parts.append(f"{days}d")
        if hours or days:
            parts.append(f"{hours}h")
        if mins or hours or days:
            parts.append(f"{mins}m")
        parts.append(f"{secs}s")
        return " ".join(parts)

    async def cmd_admin_health(self, channel_id: str, author_id: str) -> None:
        if author_id not in self.cfg.admin_ids:
            await self.send_temp_message(
                channel_id, f"<@{author_id}> Команда доступна только администраторам.", self.cfg.error_delete_delay
            )
            return

        # 1. Live Minecraft RCON check
        rcon_t0 = time.monotonic()
        try:
            rcon_resp = await self.rcon.execute("list")
            rcon_ms = int((time.monotonic() - rcon_t0) * 1000)
            self._rcon_auth_alerted = False
            rcon_line = f"`online` ({rcon_ms} ms) — `{rcon_resp or 'empty response'}`"
        except RCONAuthError:
            rcon_line = "`auth_error` (invalid RCON password)"
        except RCONUnavailableError as exc:
            rcon_line = f"`offline` ({exc})"
        except RCONError as exc:
            rcon_line = f"`error` ({exc})"

        # 2. Live Fluxer REST API check (verifies token + guild access)
        rest_t0 = time.monotonic()
        try:
            api_status, _ = await self.api_request("GET", f"/guilds/{self.cfg.guild_id}")
            rest_ms = int((time.monotonic() - rest_t0) * 1000)
            if api_status == 200:
                rest_line = f"`ok` ({rest_ms} ms, HTTP 200)"
            else:
                rest_line = f"`warning` ({rest_ms} ms, HTTP {api_status})"
        except Exception as exc:
            rest_line = f"`error` ({type(exc).__name__}: {exc})"

        # 3. Database & pending queue counts
        entries = await self.db.get_all_entries(include_pending_remove=True)
        active_cnt = sum(1 for e in entries if e.status == "active")
        pending_add_cnt = sum(1 for e in entries if e.status == "pending_add")
        pending_rem_cnt = sum(1 for e in entries if e.status == "pending_remove")

        # 4. Gateway & uptime stats
        uptime_str = self._format_duration(time.time() - self._started_at)
        if self._gateway_connected:
            gw_since = (
                self._format_duration(time.time() - self._gateway_connected_at)
                if self._gateway_connected_at
                else "?"
            )
            gw_line = f"`connected` (for {gw_since}, seq={self._seq})"
        else:
            gw_line = f"`disconnected` (seq={self._seq})"

        if self._last_event_name and self._last_event_at:
            ago = self._format_duration(time.time() - self._last_event_at)
            event_line = f"`{self._last_event_name}` ({ago} ago)"
        else:
            event_line = "`none`"

        lines = [
            "**Bot Health Check**",
            f"• **Uptime:** `{uptime_str}`",
            f"• **Minecraft RCON** (`{self.cfg.mc_rcon_host}:{self.cfg.mc_rcon_port}`, online_mode=`{self.cfg.mc_online_mode}`): {rcon_line}",
            f"• **Fluxer Gateway:** {gw_line}",
            f"• **Fluxer REST API:** {rest_line}",
            f"• **Last Gateway Event:** {event_line}",
            f"• **DB Entries:** `{len(entries)}` total (`active`: `{active_cnt}`, `pending_add`: `{pending_add_cnt}`, `pending_remove`: `{pending_rem_cnt}`)",
            f"• **Auto-revoke:** `{'enabled' if self.cfg.auto_revoke_enabled else 'disabled'}` (required role: `{'set' if self.cfg.required_role_id else 'none'}`)",
            f"• **Intervals:** retry=`{self.cfg.rcon_retry_interval}s`, role_sync=`{self.cfg.role_sync_interval}s`",
        ]
        await self.send_message(self.cfg.admin_channel_id, "\n".join(lines))

        if channel_id != self.cfg.admin_channel_id:
            await self.send_temp_message(
                channel_id, "Отчет о состоянии отправлен в админ-канал.", self.cfg.status_delete_delay
            )

    # ---------------- Revocation & Background Loops ----------------

    async def revoke_user_accounts(self, fluxer_id: str, reason: str) -> tuple[list[str], list[str]]:
        entries = await self.db.get_user_entries(fluxer_id, include_pending_remove=False)
        if not entries:
            return [], []

        removed_now: list[str] = []
        queued: list[str] = []

        for e in entries:
            if e.status == "pending_add":
                await self.db.delete_entry(e.id)
                removed_now.append(e.mc_nick)
                continue

            if await self.rcon_remove_and_kick(e.mc_nick):
                await self.db.delete_entry(e.id)
                removed_now.append(e.mc_nick)
            else:
                await self.db.mark_pending_remove(e.id)
                queued.append(e.mc_nick)

        parts = []
        if removed_now:
            parts.append(f"удалены: `{', '.join(removed_now)}`")
        if queued:
            parts.append(f"в очереди на удаление: `{', '.join(queued)}`")
        await self.log_admin(f"**REVOKE** <@{fluxer_id}> ({reason}) — {'; '.join(parts)}")
        return removed_now, queued

    async def process_pending_queue_once(self) -> None:
        pending = await self.db.get_pending_entries()
        if not pending:
            return

        done_add: list[str] = []
        done_rem: list[str] = []

        for e in pending:
            if e.status == "pending_remove":
                ok = await self.rcon_remove_and_kick(e.mc_nick)
                if not ok:
                    return  # Server is still offline
                await self.db.delete_entry(e.id)
                done_rem.append(e.mc_nick)
            elif e.status == "pending_add":
                try:
                    ok, _ = await self.rcon_add(e.mc_nick)
                    if not ok:
                        return  # Server is still offline
                    await self.db.update_status(e.id, "active")
                    done_add.append(e.mc_nick)
                    # Notify the user in the public channel without exposing the Minecraft nickname
                    await self.send_message(
                        self.cfg.whitelist_channel_id,
                        f"<@{e.fluxer_id}> Сервер снова online — твой аккаунт добавлен в WhiteList.",
                    )
                except RCONError as exc:
                    await self.log_admin(
                        f"**PENDING ERROR** Ник `{e.mc_nick}` (<@{e.fluxer_id}>) отклонен сервером: {exc}. Запись удалена."
                    )
                    await self.send_temp_message(
                        self.cfg.whitelist_channel_id,
                        f"<@{e.fluxer_id}> Не удалось добавить аккаунт в WhiteList (сервер отклонил ник). Попробуй снова командой `{self.cfg.prefix}wl <ник>`.",
                        self.cfg.error_delete_delay,
                    )
                    await self.db.delete_entry(e.id)

        if done_add or done_rem:
            summary = []
            if done_add:
                summary.append(f"добавлены: `{', '.join(done_add)}`")
            if done_rem:
                summary.append(f"удалены: `{', '.join(done_rem)}`")
            await self.log_admin(f"**QUEUE APPLIED** Сервер online — {'; '.join(summary)}")

    async def sync_roles_once(self) -> None:
        fluxer_ids = await self.db.get_active_fluxer_ids()
        for uid in fluxer_ids:
            if uid in self.cfg.admin_ids:
                continue
            state, member = await self.get_guild_member(uid)
            if state == "not_found":
                await self.revoke_user_accounts(uid, reason="вышел с сервера (фоновая сверка)")
            elif state == "ok" and member is not None:
                name = self._extract_member_name(member)
                if name:
                    await self.db.update_fluxer_name(uid, name)
                if self.cfg.required_role_id:
                    roles = [str(r) for r in member.get("roles", [])]
                    if self.cfg.required_role_id not in roles:
                        await self.revoke_user_accounts(uid, reason="потерял требуемую роль (фоновая сверка)")
            await asyncio.sleep(0.25)

    async def _rcon_retry_loop(self) -> None:
        while True:
            try:
                await self.process_pending_queue_once()
            except Exception as exc:
                log.exception("Error in RCON retry loop: %s", exc)
            await asyncio.sleep(self.cfg.rcon_retry_interval)

    async def _role_sync_loop(self) -> None:
        while True:
            await asyncio.sleep(self.cfg.role_sync_interval)
            if not self.cfg.auto_revoke_enabled:
                continue
            try:
                await self.sync_roles_once()
            except Exception as exc:
                log.exception("Error in role sync loop: %s", exc)

    # ---------------- Fluxer Gateway WebSocket ----------------

    async def get_gateway_ws_url(self) -> str:
        if self.cfg.gateway_url:
            base = self.cfg.gateway_url
        else:
            status, data = await self.api_request("GET", "/gateway/bot")
            if status != 200 or not isinstance(data, dict) or not data.get("url"):
                raise RuntimeError(f"Failed to fetch Gateway URL ({status}): {data}")
            base = data["url"]

        sep = "&" if "?" in base else "?"
        if "v=" not in base:
            base = f"{base}{sep}v=1&encoding=json"
        return base

    async def handle_dispatch(self, event_name: str, data: dict[str, Any]) -> None:
        self._last_event_name = event_name
        self._last_event_at = time.time()

        if event_name == "READY":
            self._session_id = data.get("session_id")
            self._gateway_connected = True
            self._gateway_connected_at = time.time()
            user = data.get("user") or {}
            self.bot_user_id = str(user.get("id", ""))
            log.info("Connected to Fluxer Gateway as %s (id=%s)", user.get("username"), self.bot_user_id)

        elif event_name == "RESUMED":
            self._gateway_connected = True
            self._gateway_connected_at = time.time()
            log.info("Fluxer Gateway session resumed")

        elif event_name == "MESSAGE_CREATE":
            await self.handle_message(data)

        elif event_name == "GUILD_MEMBER_REMOVE" and self.cfg.auto_revoke_enabled:
            if str(data.get("guild_id")) == self.cfg.guild_id:
                user_id = str((data.get("user") or {}).get("id", ""))
                if user_id and user_id not in self.cfg.admin_ids:
                    await self.revoke_user_accounts(user_id, reason="вышел с сервера")

        elif event_name == "GUILD_MEMBER_UPDATE" and self.cfg.auto_revoke_enabled:
            if str(data.get("guild_id")) == self.cfg.guild_id and self.cfg.required_role_id:
                user_id = str((data.get("user") or {}).get("id", ""))
                roles = data.get("roles")
                if user_id and user_id not in self.cfg.admin_ids and isinstance(roles, list):
                    if self.cfg.required_role_id not in [str(r) for r in roles]:
                        # Re-check via REST in case the Gateway payload is partial
                        state, member = await self.get_guild_member(user_id)
                        if state == "ok" and member is not None:
                            actual_roles = [str(r) for r in member.get("roles", [])]
                            if self.cfg.required_role_id not in actual_roles:
                                await self.revoke_user_accounts(user_id, reason="снята требуемая роль")

    async def _heartbeat_loop(self, ws, interval_ms: int) -> None:
        interval = max(interval_ms / 1000.0, 5.0)
        while True:
            await asyncio.sleep(interval)
            await ws.send(json.dumps({"op": 1, "d": self._seq}))

    async def run(self) -> None:
        await self.db.init()
        self.http = aiohttp.ClientSession()
        await self.check_rcon_on_startup()
        self._bg_tasks = [
            asyncio.create_task(self._rcon_retry_loop()),
            asyncio.create_task(self._role_sync_loop()),
        ]

        backoff = 2
        try:
            while True:
                hb_task: Optional[asyncio.Task] = None
                try:
                    ws_url = await self.get_gateway_ws_url()
                    log.info("Connecting to Gateway: %s", ws_url)
                    async with websockets.connect(ws_url, max_size=8 * 1024 * 1024) as ws:
                        backoff = 2
                        async for raw in ws:
                            pkt = json.loads(raw)
                            op = pkt.get("op")
                            d = pkt.get("d")
                            s = pkt.get("s")
                            t = pkt.get("t")

                            if s is not None:
                                self._seq = s

                            if op == 10:  # HELLO
                                interval_ms = int((d or {}).get("heartbeat_interval", 41250))
                                if hb_task:
                                    hb_task.cancel()
                                hb_task = asyncio.create_task(self._heartbeat_loop(ws, interval_ms))

                                if self._session_id and self._seq is not None:
                                    await ws.send(
                                        json.dumps(
                                            {
                                                "op": 6,
                                                "d": {
                                                    "token": self.cfg.bot_token,
                                                    "session_id": self._session_id,
                                                    "seq": self._seq,
                                                },
                                            }
                                        )
                                    )
                                else:
                                    await ws.send(
                                        json.dumps(
                                            {
                                                "op": 2,
                                                "d": {
                                                    "token": self.cfg.bot_token,
                                                    "properties": {
                                                        "os": "Linux",
                                                        "browser": "fluxer-mc-wl",
                                                        "device": "fluxer-mc-wl",
                                                    },
                                                    "ignored_events": ["TYPING_START", "PRESENCE_UPDATE"],
                                                },
                                            }
                                        )
                                    )

                            elif op == 1:  # Server requested immediate heartbeat
                                await ws.send(json.dumps({"op": 1, "d": self._seq}))

                            elif op == 7:  # RECONNECT
                                log.info("Gateway requested reconnect (op 7)")
                                break

                            elif op == 9:  # INVALID SESSION
                                log.warning("Invalid Session (op 9), reconnecting with a new Identify")
                                self._session_id = None
                                self._seq = None
                                break

                            elif op == 0 and t:
                                asyncio.create_task(self.handle_dispatch(t, d or {}))

                except Exception as exc:
                    self._gateway_connected = False
                    log.warning("Gateway disconnected (%s). Retrying in %ss...", exc, backoff)
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 60)
                finally:
                    self._gateway_connected = False
                    if hb_task:
                        hb_task.cancel()
        finally:
            for task in self._bg_tasks:
                task.cancel()
            await self.http.close()
            await self.db.close()


if __name__ == "__main__":
    config = Config.from_env()
    asyncio.run(FluxerWhitelistBot(config).run())
