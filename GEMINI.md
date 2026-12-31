# Project Context: Fluxer Minecraft Whitelist Bot
Этот файл предназначен для Gemini CLI и Antigravity как единый источник правды по архитектуре, требованиям и ограничениям проекта.

## 1. Цель проекта
Автономный бот в одном Docker-контейнере (Python 3.12), связывающий self-hosted сервер Fluxer с сервером Minecraft через Source RCON для автоматического управления вайтлистом.
Внешние оркестраторы (n8n, Astrokat) намеренно не используются внутри этого проекта — Astrokat на сервере может работать параллельно (выдавать роли по реакциям и занимать префикс `!`), а этот бот отвечает только за вайтлист и использует собственный настраиваемый префикс (`BOT_PREFIX`).

## 2. Согласованные бизнес-правила (НЕ нарушать)
**Модель аккаунтов (`is_primary`):**
- Обычный пользователь может привязать и менять только один основной Minecraft-аккаунт (`is_primary = 1`).
- Администраторы (`ADMIN_IDS` из `.env`) могут привязывать дополнительные аккаунты (`is_primary = 0`) через `<prefix>w @user <nick>`. Если у юзера еще нет основного, первый привязанный админом становится основным.
- Пользователь не может изменять или удалять дополнительные аккаунты.
- Один Minecraft-ник (case-insensitive, `mc_nick_lower`) не может принадлежать двум пользователям одновременно.

**Приватность в публичном канале (`WHITELIST_CHANNEL_ID`):**
- Любое командное сообщение пользователя в `WHITELIST_CHANNEL_ID` должно немедленно удаляться ботом.
- Сообщения об успешном добавлении/изменении остаются в канале, содержат упоминание пользователя Fluxer (`<@user_id>`), но никогда не выводят Minecraft-никнейм.
- Ответы на `<prefix>mywl` / `<prefix>status` и сообщения об ошибках выводятся в том же канале и автоудаляются через `STATUS_DELETE_DELAY` / `ERROR_DELETE_DELAY` секунд.
- Полная таблица `<prefix>wlist` и аудит-логи всегда отправляются строго в закрытый `ADMIN_CHANNEL_ID`.

**Отказоустойчивость (Minecraft оффлайн):**
- Если RCON недоступен, записи получают статус `pending_add` или `pending_remove`.
- Пользователю явно сообщается, добавлен ли аккаунт сразу или попадет в вайтлист после включения сервера.
- Фоновый цикл `_rcon_retry_loop` (раз в `RCON_RETRY_INTERVAL` сек) применяет очередь (сначала `pending_remove`, затем `pending_add`).

**Отзыв доступа (`AUTO_REVOKE_ENABLED`):**
- При выходе пользователя с сервера Fluxer (`GUILD_MEMBER_REMOVE`) или потере роли `REQUIRED_ROLE_ID` (`GUILD_MEMBER_UPDATE`) удаляются все его аккаунты (`is_primary = 1` и `0`) с отправкой `whitelist remove` + `kick`.
- Дополнительно работает фоновая сверка `_role_sync_loop` через REST API (раз в `ROLE_SYNC_INTERVAL` сек), страхующая от пропущенных WebSocket-событий.
- Функцию можно безопасно отключить флагом `AUTO_REVOKE_ENABLED=false` без поломки остальной логики.

**Безопасность и режимы Minecraft:**
- Жесткая валидация ника регуляркой `^[a-zA-Z0-9_]{3,16}$` обязательна (защита от RCON-инъекций).
- Поддерживаются оба режима через `MC_ONLINE_MODE`: `true` (проверка через Mojang API + сохранение UUID) и `false` (offline-mode).
- Кулдаун на смену основного ника (`CHANGE_COOLDOWN_HOURS`) применяется к обычным пользователям (админы освобождены).
- При смене/удалении активного ника всегда выполняются `whitelist remove <nick>` и `kick <nick> <KICK_REASON>`.

## 3. Архитектура и файлы
- `app/rcon.py` — асинхронный Source RCON-клиент (`AsyncRCONClient`) на `asyncio.open_connection` с `asyncio.Lock`. Открывает короткое соединение на батч команд, не боится перезапусков Minecraft.
- `app/db.py` — `WhitelistDB` на `aiosqlite` (WAL mode). Таблица `whitelist_entries` с частичными уникальными индексами `idx_unique_active_nick` и `idx_unique_primary_user`.
- `app/bot.py` — `Config` + `FluxerWhitelistBot`. Прямой клиент к self-hosted Fluxer REST API (`aiohttp`) и Gateway WebSocket (`websockets`), без сторонних оберток.
- `docker-compose.yml` / `Dockerfile` / `.env.example` — деплой в одном контейнере с томом `./data:/data`.

## 4. Специфика self-hosted Fluxer
Fluxer — самостоятельная self-hosted платформа на собственном домене, не использующая серверы Discord.
Базовый URL API задается через `FLUXER_API_URL` (уточняется через `/.well-known/fluxer`).
В Identify-пакете Gateway не используются Discord intents — вместо них передается `ignored_events`.
Важно проверить при первом живом тесте на реальном инстансе Fluxer:
- Формат ответа `GET /gateway/bot` (при необходимости переопределить через `FLUXER_GATEWAY_URL`).
- Структуру payload для событий `MESSAGE_CREATE`, `GUILD_MEMBER_REMOVE`, `GUILD_MEMBER_UPDATE` (особенно поля `member.roles` и `user.id`).
- Ответ `GET /guilds/{guild_id}/members/{user_id}` и статус-код при отсутствии участника (ожидается `404`).
- Поддержку `DELETE /channels/{channel_id}/messages/{message_id}` с правами бота `Manage Messages`.

## 5. План дальнейших доработок (Roadmap / TODO)
- [ ] Провести первый живой тест подключения к self-hosted Fluxer Gateway и проверить логи `handle_dispatch`.
- [ ] Убедиться, что `GUILD_MEMBER_REMOVE` и `GUILD_MEMBER_UPDATE` приходят в ожидаемом формате, либо адаптировать парсинг под фактический payload сервера.
- [ ] Добавить unit-тесты (`pytest` + `pytest-asyncio`) для `app/db.py`, `app/rcon.py` (с mock TCP-сервером) и бизнес-логики команд (кулдаун, primary vs extra, pending-очередь).
- [ ] (Опционально) Добавить GitHub Actions workflow для линтинга (`ruff`) и автосборки Docker-образа.
- [ ] (Опционально) Добавить экспорт таблицы `<prefix>wlist` в `.csv` файл, если список игроков вырастет.

## 6. Правила работы для AI-агента
- Не коммить `.env` и `./data/whitelist.db`. Любые новые переменные окружения добавляй одновременно в `Config.from_env()`, `.env.example` и `README.md`.
- Не ослабляй `MC_NICK_RE` и не допускай попадания непроверенного пользовательского ввода в RCON-команды.
- Сохраняй правило приватности: Minecraft-ники не должны появляться в постоянных сообщениях `WHITELIST_CHANNEL_ID`.
- При изменении схемы SQLite в `app/db.py` обеспечивай обратную совместимость (миграции `ALTER TABLE` или безопасные дефолты), чтобы не ломать существующую БД `/data/whitelist.db`.
