import asyncio
import struct
from typing import Iterable


class RCONError(Exception):
    pass


class RCONAuthError(RCONError):
    pass


class RCONUnavailableError(RCONError):
    pass


class AsyncRCONClient:
    SERVERDATA_AUTH = 3
    SERVERDATA_AUTH_RESPONSE = 2
    SERVERDATA_EXECCOMMAND = 2
    SERVERDATA_RESPONSE_VALUE = 0

    def __init__(self, host: str, port: int, password: str, timeout: float = 5.0):
        self.host = host
        self.port = port
        self.password = password
        self.timeout = timeout
        self._lock = asyncio.Lock()

    @staticmethod
    def _pack(req_id: int, pkt_type: int, payload: str) -> bytes:
        body = payload.encode("utf-8") + b"\x00\x00"
        length = 8 + len(body)
        return struct.pack("<iii", length, req_id, pkt_type) + body

    async def _read_packet(self, reader: asyncio.StreamReader) -> tuple[int, int, str]:
        raw_len = await asyncio.wait_for(reader.readexactly(4), timeout=self.timeout)
        (length,) = struct.unpack("<i", raw_len)
        if length < 10 or length > 65536:
            raise RCONError(f"Некорректная длина RCON-пакета: {length}")
        data = await asyncio.wait_for(reader.readexactly(length), timeout=self.timeout)
        req_id, pkt_type = struct.unpack("<ii", data[:8])
        payload = data[8:-2].decode("utf-8", errors="replace")
        return req_id, pkt_type, payload

    async def execute_many(self, commands: Iterable[str]) -> list[str]:
        cmds = list(commands)
        if not cmds:
            return []

        async with self._lock:
            writer = None
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(self.host, self.port),
                    timeout=self.timeout,
                )

                # Авторизация
                writer.write(self._pack(1, self.SERVERDATA_AUTH, self.password))
                await asyncio.wait_for(writer.drain(), timeout=self.timeout)

                auth_id, auth_type, _ = await self._read_packet(reader)
                # Некоторые серверы сначала шлют пустой RESPONSE_VALUE перед AUTH_RESPONSE
                if auth_type == self.SERVERDATA_RESPONSE_VALUE:
                    auth_id, auth_type, _ = await self._read_packet(reader)

                if auth_id == -1:
                    raise RCONAuthError("Неверный пароль RCON")

                results: list[str] = []
                req_id = 2
                for cmd in cmds:
                    writer.write(self._pack(req_id, self.SERVERDATA_EXECCOMMAND, cmd))
                    await asyncio.wait_for(writer.drain(), timeout=self.timeout)
                    _, _, resp = await self._read_packet(reader)
                    results.append(resp.strip())
                    req_id += 1

                return results

            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError) as exc:
                raise RCONUnavailableError(f"Minecraft RCON недоступен: {exc}") from exc
            finally:
                if writer is not None:
                    writer.close()
                    try:
                        await writer.wait_closed()
                    except Exception:
                        pass

    async def execute(self, command: str) -> str:
        res = await self.execute_many([command])
        return res[0] if res else ""
