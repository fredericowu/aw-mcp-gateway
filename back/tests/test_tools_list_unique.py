"""Root tools/list must never repeat a tool name.

Overlapping reload() calls (HTTP /reload + the periodic rescan) used to both
start the same upstream and each append its tools to agg_tools, so tools/list
listed 13 upstreams 2x-3x. reload() is now serialised and _add_route replaces
by public name.
"""

from __future__ import annotations

import asyncio

from gateway import config as config_module
from gateway.server import Gateway

SPEC = {
    "type": "stdio", "enabled": True,
    "command": "python3", "args": ["-m", "gateway.examples.echo_server"],
}


async def _names(gw: Gateway) -> list[str]:
    r = await gw.handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    return [t["name"] for t in r["result"]["tools"]]


async def test_concurrent_reloads_do_not_duplicate_tools():
    original = config_module.load_mcp_servers
    config_module.load_mcp_servers = lambda: {"svc": SPEC}
    gw = Gateway(["svc"])
    try:
        reports = await asyncio.gather(*(gw.reload() for _ in range(3)))
        # exactly one caller ran the scan; the others coalesced into it
        assert sum(not r.get("coalesced") for r in reports) == 1
        names = await _names(gw)
        assert names and len(names) == len(set(names))
        await gw.reload()
        assert len(await _names(gw)) == len(names)
    finally:
        config_module.load_mcp_servers = original
        for upstream in gw.upstreams.values():
            await upstream.stop()


async def test_overlapping_reload_returns_immediately_and_applies_late_change():
    original = config_module.load_mcp_servers
    servers = {"svc": SPEC}
    config_module.load_mcp_servers = lambda: servers
    gw = Gateway(["svc", "svc2"])
    try:
        first = asyncio.create_task(gw.reload())
        await asyncio.sleep(0)  # first reload now holds the lock
        servers["svc2"] = SPEC  # config change arrives mid-scan
        second = await asyncio.wait_for(gw.reload(), timeout=0.5)
        assert second["coalesced"] is True
        await first
        assert {"svc", "svc2"} <= set(gw.upstreams)
    finally:
        config_module.load_mcp_servers = original
        for upstream in gw.upstreams.values():
            await upstream.stop()


async def test_add_route_is_idempotent_by_public_name():
    gw = Gateway([])
    tool = {"name": "echo", "description": "d"}
    gw._add_route("svc", tool)
    gw._add_route("svc", {**tool, "description": "new"})
    assert await _names(gw) == ["svc__echo"]
    assert "new" in gw.agg_tools[0]["description"]
