import asyncio
import logging
import socket
import struct
from typing import Iterable

log = logging.getLogger("fluxer-mc-wl.rcon")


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
            raise RCONError(f"Invalid RCON packet length: {length}")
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
            stage = "connect"
            try:
                log.debug("Connecting to RCON at %s:%s (timeout=%ss)", self.host, self.port, self.timeout)
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(self.host, self.port),
                    timeout=self.timeout,
                )

                # Authenticate
                stage = "auth"
                writer.write(self._pack(1, self.SERVERDATA_AUTH, self.password))
                await asyncio.wait_for(writer.drain(), timeout=self.timeout)

                auth_id, auth_type, _ = await self._read_packet(reader)
                # Some servers send an empty RESPONSE_VALUE packet before AUTH_RESPONSE
                if auth_type == self.SERVERDATA_RESPONSE_VALUE:
                    auth_id, auth_type, _ = await self._read_packet(reader)

                if auth_id == -1:
                    raise RCONAuthError(
                        f"Invalid RCON password for {self.host}:{self.port}"
                    )

                stage = "command"
                results: list[str] = []
                req_id = 2
                for cmd in cmds:
                    writer.write(self._pack(req_id, self.SERVERDATA_EXECCOMMAND, cmd))
                    await asyncio.wait_for(writer.drain(), timeout=self.timeout)
                    _, _, resp = await self._read_packet(reader)
                    results.append(resp.strip())
                    req_id += 1

                return results

            except socket.gaierror as exc:
                msg = f"DNS lookup failed for RCON host {self.host}:{self.port}: {exc}"
                log.warning(msg)
                raise RCONUnavailableError(msg) from exc
            except asyncio.TimeoutError as exc:
                msg = f"RCON timeout during '{stage}' at {self.host}:{self.port} after {self.timeout}s"
                log.warning(msg)
                raise RCONUnavailableError(msg) from exc
            except asyncio.IncompleteReadError as exc:
                msg = (
                    f"RCON connection closed unexpectedly during '{stage}' at {self.host}:{self.port} "
                    f"(expected {exc.expected} bytes, got {len(exc.partial)})"
                )
                log.warning(msg)
                raise RCONUnavailableError(msg) from exc
            except OSError as exc:
                msg = f"RCON connection error during '{stage}' at {self.host}:{self.port}: {type(exc).__name__}: {exc}"
                log.warning(msg)
                raise RCONUnavailableError(msg) from exc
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
