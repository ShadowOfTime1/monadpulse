import asyncio
import httpx
import logging
import os
import random

log = logging.getLogger("monadpulse.rpc")

MAX_TRIES = 6


class Busy(Exception):
    """Rate limited or temporarily broken upstream, worth another try."""


class MonadRPC:
    def __init__(self, url: str, concurrency: int | None = None):
        self.url = url
        self._semaphore = asyncio.Semaphore(concurrency or int(os.environ.get("RPC_CONCURRENCY", "50")))
        self._client = httpx.AsyncClient(timeout=30)
        self._id = 0

    async def _call(self, method: str, params: list = None) -> dict:
        async with self._semaphore:
            self._id += 1
            payload = {
                "jsonrpc": "2.0",
                "method": method,
                "params": params or [],
                "id": self._id,
            }
            for attempt in range(MAX_TRIES):
                try:
                    resp = await self._client.post(self.url, json=payload)
                    if resp.status_code == 429 or resp.status_code >= 500:
                        raise Busy(f"HTTP {resp.status_code}")
                    try:
                        data = resp.json()
                    except ValueError:
                        raise Busy(f"non-JSON reply, HTTP {resp.status_code}")
                    if "error" in data:
                        if "limit" in str(data["error"].get("message", "")).lower():
                            raise Busy(str(data["error"]))
                        raise Exception(f"RPC error: {data['error']}")
                    return data.get("result")
                except (Busy, httpx.TransportError):
                    if attempt == MAX_TRIES - 1:
                        raise
                    await asyncio.sleep(min(8, 0.5 * 2 ** attempt) + random.random() / 2)

    async def get_block_number(self) -> int:
        result = await self._call("eth_blockNumber")
        return int(result, 16)

    async def get_block(self, number: int) -> dict | None:
        hex_num = hex(number)
        result = await self._call("eth_getBlockByNumber", [hex_num, False])
        if result is None:
            return None
        return {
            "block_number": int(result["number"], 16),
            "timestamp": int(result["timestamp"], 16),
            "proposer_address": result["miner"].lower(),
            "tx_count": len(result.get("transactions", [])),
            "gas_used": int(result["gasUsed"], 16),
            "base_fee": int(result.get("baseFeePerGas", "0x0"), 16),
            "hash": result["hash"],
        }

    async def get_client_version(self) -> str:
        return await self._call("web3_clientVersion")

    async def get_epoch(self) -> int | None:
        """Call staking precompile getEpoch() — 0x757991a8 is the selector."""
        try:
            result = await self._call("eth_call", [{
                "to": "0x0000000000000000000000000000000000001000",
                "data": "0x757991a8",
            }, "latest"])
            # ABI-encoded: first 32 bytes (64 hex chars after 0x) = epoch number
            return int(result[2:66], 16)
        except Exception as e:
            log.warning(f"getEpoch failed: {e}")
            return None

    async def get_stake_logs(self, from_block: int, to_block: int) -> list:
        """Fetch logs from staking precompile in the given block range."""
        result = await self._call("eth_getLogs", [{
            "address": "0x0000000000000000000000000000000000001000",
            "fromBlock": hex(from_block),
            "toBlock": hex(to_block),
        }])
        return result or []

    async def close(self):
        await self._client.aclose()
