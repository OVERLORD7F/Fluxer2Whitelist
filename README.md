# Fluxer2Whitelist

A lightweight, standalone Python bot that manages a Minecraft server whitelist through a self-hosted **Fluxer** server and **Source RCON**.

## Features

- **1 Fluxer account = 1 primary Minecraft nickname** — users can bind and update their own primary account with a configurable cooldown (`CHANGE_COOLDOWN_HOURS`).
- **One-time typo grace window** — right after first registration, users get 1 instant free correction within `FIRST_CHANGE_GRACE_MINUTES` (default `15` min) so a typo doesn't lock them behind a 24–48h cooldown. After that single fix (or once the window expires), the full global cooldown applies.
- **Admin-managed extra accounts** — admins can bind secondary accounts to any user; regular users can only modify their primary account.
- **Public channel privacy** — command messages in `WHITELIST_CHANNEL_ID` are deleted immediately; confirmation messages mention the Fluxer user without exposing the Minecraft nickname; status and error replies auto-delete after a short delay.
- **Online & offline mode support** — supports both `offline-mode` (case-insensitive uniqueness) and `online-mode` (verification & UUID lookup via the Mojang API).
- **Offline server resilience** — when Minecraft RCON is unreachable, changes are queued as `pending_add` / `pending_remove` in SQLite and applied automatically once the server comes back online.
- **Auto-revoke on leave or role loss** — removes all bound accounts (primary and extra) via Gateway events (`GUILD_MEMBER_REMOVE`, `GUILD_MEMBER_UPDATE`) with a periodic REST API reconciliation loop as a safety net.
- **Immediate kick on change/removal** — sends both `whitelist remove` and `kick` whenever a nickname is replaced or revoked.
- **Customizable prefix** (`BOT_PREFIX`) and dedicated admin channel for audit logs and the full whitelist table.

## Commands

Default prefix is `$` (configurable via `BOT_PREFIX` in `.env`).

### User Commands (`WHITELIST_CHANNEL_ID`)
| Command | Description |
| :--- | :--- |
| `$wl <nick>` | Bind or change your primary Minecraft nickname |
| `$mywl` / `$status` | Show your linked accounts (auto-deleted after `STATUS_DELETE_DELAY` sec) |
| `$whelp` | Show command help |

### Admin Commands (`ADMIN_IDS`)
| Command | Description |
| :--- | :--- |
| `$w <@user \| user_id> <nick>` | Bind an account to a user (first becomes primary, subsequent ones are extra) |
| `$wdel <nick \| @user \| user_id>` | Remove a specific nickname or all accounts of a user |
| `$wlist` | Print the full whitelist table strictly in `ADMIN_CHANNEL_ID` |
| `$wsync` | Force-sync SQLite with Minecraft (useful after a wipe) and re-check member roles |
| `$whealth` | Show RCON, Fluxer Gateway/REST, DB, pending queue, and uptime status in `ADMIN_CHANNEL_ID` |

## Quick Start (Prebuilt Image from GHCR)

The included `docker-compose.yml` pulls the prebuilt image from `ghcr.io/overlord7f/fluxer2whitelist:${IMAGE_TAG:-latest}` (default `latest`; set `IMAGE_TAG=dev` in `.env` to follow the `dev` branch):

```yaml
services:
  fluxer-mc-wl:
    image: ghcr.io/overlord7f/fluxer2whitelist:${IMAGE_TAG:-latest}
    container_name: fluxer-mc-wl
    restart: unless-stopped
    env_file:
      - .env
    volumes:
      - ./data:/data
```

1. Copy `.env.example` to `.env` and fill in your Fluxer token, IDs, and RCON settings.
2. Check your self-hosted Fluxer API URL at `https://<your-domain>/.well-known/fluxer` (`endpoints.api`, append `/v1` if missing).
3. Grant the bot these permissions in Fluxer: `View Channels`, `Send Messages`, `Read Message History`, `Manage Messages`.
4. Enable whitelist and RCON in Minecraft's `server.properties`:
   ```properties
   white-list=true
   enforce-whitelist=true
   enable-rcon=true
   rcon.port=25575
   rcon.password=SUPER_SECRET_RCON_PASSWORD
   ```
   Never expose port `25575` publicly — keep it on an internal Docker or LAN network.
5. Start the container:
   ```bash
   docker compose pull
   docker compose up -d
   docker compose logs -f fluxer-mc-wl
   ```

## Local Build

```bash
cp .env.example .env
docker compose up -d --build
```

## CI/CD Workflows

- **`.github/workflows/ci.yml`** — runs on pushes and PRs to `dev` and `main`: Python syntax check (`py_compile`), `ruff` lint (`F,E9`), and a test `docker build` (no push).
- **`.github/workflows/docker-publish.yml`** — runs on pushes/merges to `main` (`:latest`), `dev` (`:dev`), and `v*.*.*` tags: builds and pushes the image to `ghcr.io/overlord7f/fluxer2whitelist`.

## Project Structure

```text
Fluxer2Whitelist/
├── .github/workflows/   # CI and Docker publish workflows
├── .env.example         # Environment variable template
├── .gitignore
├── Dockerfile
├── GEMINI.md            # AI agent context & architecture rules
├── README.md
├── docker-compose.yml
├── requirements.txt
└── app/
    ├── __init__.py
    ├── bot.py           # Fluxer REST + Gateway client, commands, background loops
    ├── db.py            # SQLite storage (WAL mode, partial unique indexes, migrations)
    └── rcon.py          # Async Source RCON client
```
