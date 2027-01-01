# Project Context: Fluxer Minecraft Whitelist Bot
This file serves as the single source of truth for Gemini CLI and Antigravity regarding project architecture, requirements, and constraints.

## 1. Project Goal
A standalone bot in a single Docker container (Python 3.12) that connects a self-hosted Fluxer server to a Minecraft server via Source RCON for automated whitelist management.
External orchestrators (n8n, Astrokat) are intentionally not used inside this project — Astrokat may run alongside it on the server (assigning roles by reaction and using the `!` prefix), while this bot handles only the whitelist and uses its own configurable prefix (`BOT_PREFIX`).

## 2. Agreed Business Rules (DO NOT violate)
**Account Model (`is_primary`):**
- A regular user can bind and change only one primary Minecraft account (`is_primary = 1`).
- Administrators (`ADMIN_IDS` from `.env`) can bind extra accounts (`is_primary = 0`) via `<prefix>w @user <nick>`. If a user has no primary account yet, the first account bound by an admin becomes primary.
- Regular users cannot modify or delete extra accounts.
- One Minecraft nickname (case-insensitive, `mc_nick_lower`) cannot belong to two users simultaneously.

**Privacy in the Public Channel (`WHITELIST_CHANNEL_ID`):**
- Any user command message in `WHITELIST_CHANNEL_ID` must be deleted immediately by the bot.
- Success messages for add/change remain in the channel, mention the Fluxer user (`<@user_id>`), and never expose the Minecraft nickname.
- Replies to `<prefix>mywl` / `<prefix>status` and error messages are posted in the same channel and auto-deleted after `STATUS_DELETE_DELAY` / `ERROR_DELETE_DELAY` seconds.
- The full `<prefix>wlist` table and audit logs are always sent strictly to the private `ADMIN_CHANNEL_ID`.

**Offline Resilience (Minecraft offline):**
- If RCON is unreachable, entries receive status `pending_add` or `pending_remove`.
- The user is explicitly told whether the account was added immediately or will be whitelisted once the server comes back online.
- The background loop `_rcon_retry_loop` (every `RCON_RETRY_INTERVAL` sec) applies the queue (`pending_remove` first, then `pending_add`).

**Access Revocation (`AUTO_REVOKE_ENABLED`):**
- When a user leaves the Fluxer server (`GUILD_MEMBER_REMOVE`) or loses `REQUIRED_ROLE_ID` (`GUILD_MEMBER_UPDATE`), all of their accounts (`is_primary = 1` and `0`) are removed with `whitelist remove` + `kick`.
- A background reconciliation loop `_role_sync_loop` runs via the REST API (every `ROLE_SYNC_INTERVAL` sec) as a safety net for missed WebSocket events.
- This feature can be safely disabled with `AUTO_REVOKE_ENABLED=false` without breaking the rest of the logic.

**Security & Minecraft Modes:**
- Strict nickname validation with `^[a-zA-Z0-9_]{3,16}$` is mandatory (protects against RCON injection).
- Both modes are supported via `MC_ONLINE_MODE`: `true` (Mojang API verification + UUID storage) and `false` (offline-mode).
- Primary nickname change cooldown (`CHANGE_COOLDOWN_HOURS`) applies to regular users (admins are exempt).
- Removing or changing an active nickname always executes `whitelist remove <nick>` and `kick <nick> <KICK_REASON>`.

## 3. Architecture & Files
- `app/rcon.py` — async Source RCON client (`AsyncRCONClient`) built on `asyncio.open_connection` with `asyncio.Lock`. Opens a short-lived connection per command batch, resilient to Minecraft restarts.
- `app/db.py` — `WhitelistDB` on `aiosqlite` (WAL mode). Table `whitelist_entries` with partial unique indexes `idx_unique_active_nick` and `idx_unique_primary_user`.
- `app/bot.py` — `Config` + `FluxerWhitelistBot`. Direct client for self-hosted Fluxer REST API (`aiohttp`) and Gateway WebSocket (`websockets`), with no third-party wrapper.
- `docker-compose.yml` / `Dockerfile` / `.env.example` — single-container deployment with `./data:/data` volume. Pulls `ghcr.io/overlord7f/fluxer2whitelist:${IMAGE_TAG:-latest}` (`latest` or `dev`).

## 4. Self-Hosted Fluxer Specifics
Fluxer is a standalone self-hosted platform on a custom domain and does not use Discord servers.
The API base URL is configured via `FLUXER_API_URL` (discoverable via `/.well-known/fluxer`).
The Gateway Identify packet does not use Discord intents — it passes `ignored_events` instead.
Things to verify during live testing on the real Fluxer instance:
- Response format of `GET /gateway/bot` (override via `FLUXER_GATEWAY_URL` if needed).
- Payload structure for `MESSAGE_CREATE`, `GUILD_MEMBER_REMOVE`, `GUILD_MEMBER_UPDATE` (especially `member.roles` and `user.id`).
- Response of `GET /guilds/{guild_id}/members/{user_id}` and status code for missing members (expected `404`).
- Support for `DELETE /channels/{channel_id}/messages/{message_id}` with bot permission `Manage Messages`.

## 5. Roadmap / TODO
- [ ] Run the first live test connecting to the self-hosted Fluxer Gateway and inspect `handle_dispatch` logs.
- [ ] Verify that `GUILD_MEMBER_REMOVE` and `GUILD_MEMBER_UPDATE` match the expected payload format, or adapt parsing accordingly.
- [ ] Add unit tests (`pytest` + `pytest-asyncio`) for `app/db.py`, `app/rcon.py` (with a mock TCP server), and command business logic (cooldown, primary vs extra, pending queue).
- [x] Add GitHub Actions workflows for linting (`ruff`) and Docker image publishing.
- [ ] (Optional) Add `.csv` export for `<prefix>wlist` if the player list grows.

## 6. Rules for AI Agents
- Never commit `.env` or `./data/whitelist.db`. Add any new environment variables simultaneously to `Config.from_env()`, `.env.example`, and `README.md`.
- Never weaken `MC_NICK_RE` or allow unvalidated user input into RCON commands.
- Preserve the privacy rule: Minecraft nicknames must never appear in persistent messages in `WHITELIST_CHANNEL_ID`.
- When changing the SQLite schema in `app/db.py`, maintain backward compatibility (`ALTER TABLE` migrations or safe defaults) so existing `/data/whitelist.db` files keep working.
