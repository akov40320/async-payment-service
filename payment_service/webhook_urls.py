"""Resolve once and connect to the vetted IP, preserving HTTP Host and TLS SNI."""
import asyncio
import ipaddress
import socket

import httpx


class UnsafeWebhookTarget(ValueError):
    pass


def public_address(address: str) -> bool:
    ip = ipaddress.ip_address(address)
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped:
            return public_address(str(ip.ipv4_mapped))
        # Do not accept IPv6 transition mechanisms that embed IPv4 targets.
        if (ip.sixtofour or ip.teredo
                or ip not in ipaddress.ip_network("2000::/3")):
            return False
    return ip.is_global and not ip.is_multicast and not ip.is_reserved and not ip.is_loopback


async def resolve_target(value: str, *, allow_private: bool = False) -> tuple[httpx.URL, str, str]:
    url = httpx.URL(value)
    if url.scheme not in {"http", "https"} or not url.host or url.userinfo:
        raise UnsafeWebhookTarget("Invalid webhook URL")
    hostname = url.raw_host.decode("ascii")
    if "%" in hostname:
        raise UnsafeWebhookTarget("Scoped address is not supported")
    port = url.port or (443 if url.scheme == "https" else 80)
    addresses = await asyncio.get_running_loop().getaddrinfo(
        hostname, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP,
    )
    ips = list(dict.fromkeys(entry[4][0] for entry in addresses))
    if not ips or (not allow_private and any(not public_address(ip) for ip in ips)):
        raise UnsafeWebhookTarget("Webhook resolves to a non-public address")
    # Prefer IPv4 where available (many container networks are IPv4-only).
    ip = next((address for address in ips if ":" not in address), ips[0])
    host = f"[{hostname}]" if ":" in hostname else hostname
    if url.port is not None:
        host += f":{url.port}"
    return url.copy_with(host=ip), host, hostname
