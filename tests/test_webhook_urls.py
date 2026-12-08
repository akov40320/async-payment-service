import asyncio
import socket
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest

from payment_service.repositories.webhooks import WebhookItem
from payment_service.services import WebhookSender
from payment_service.webhook_urls import UnsafeWebhookTarget, public_address, resolve_target


@pytest.mark.parametrize("ip", ["127.0.0.1", "10.0.0.1", "172.16.0.1", "192.168.1.1",
                                "169.254.169.254", "100.64.0.1", "0.0.0.0", "224.0.0.1",
                                "::1", "fc00::1", "fe80::1", "::ffff:127.0.0.1", "64:ff9b::a00:1",
                                "2002:7f00:1::1"])
def test_private_and_special_addresses_are_blocked(ip):
    assert not public_address(ip)


@pytest.mark.parametrize("ip", ["1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"])
def test_public_addresses_allowed(ip):
    assert public_address(ip)


def fake_dns(monkeypatch, *ips):
    result = [(socket.AF_INET6 if ":" in ip else socket.AF_INET, socket.SOCK_STREAM,
               socket.IPPROTO_TCP, "", (ip, 443)) for ip in ips]
    resolver = AsyncMock(return_value=result)
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", resolver)
    return resolver


async def test_dns_rebinding_is_prevented_by_pinning(monkeypatch):
    resolver = fake_dns(monkeypatch, "1.1.1.1")
    url, host, sni = await resolve_target("https://callback.example:8443/path?q=x")
    assert str(url) == "https://1.1.1.1:8443/path?q=x"
    assert host == "callback.example:8443" and sni == "callback.example"
    resolver.assert_awaited_once()


async def test_mixed_public_private_dns_rejected(monkeypatch):
    fake_dns(monkeypatch, "1.1.1.1", "127.0.0.1")
    with pytest.raises(UnsafeWebhookTarget):
        await resolve_target("https://callback.example/")


async def test_local_webhooks_require_explicit_opt_in(monkeypatch):
    fake_dns(monkeypatch, "127.0.0.1")
    with pytest.raises(UnsafeWebhookTarget):
        await resolve_target("http://localhost:9000/hook")
    url, host, _ = await resolve_target("http://localhost:9000/hook", allow_private=True)
    assert str(url) == "http://127.0.0.1:9000/hook" and host == "localhost:9000"


async def test_private_callback_does_not_send_http(monkeypatch):
    fake_dns(monkeypatch, "169.254.169.254")
    repo = AsyncMock()
    item = WebhookItem(uuid4(), uuid4(), "http://internal.example/", {}, 1)
    repo.claim.return_value = item

    def forbidden_client():
        pytest.fail("Unsafe destination reached HTTP layer")

    assert await WebhookSender(repo, forbidden_client).deliver_one()
    repo.finish.assert_awaited_once_with(item, "UnsafeWebhookTarget")


async def test_real_local_http_connection_in_dev_mode():
    requests = []

    async def receive(reader, writer):
        try:
            headers = await reader.readuntil(b"\r\n\r\n")
            lines = headers.decode().split("\r\n")
            length = next(int(line.split(":", 1)[1]) for line in lines
                          if line.lower().startswith("content-length:"))
            body = await reader.readexactly(length)
            requests.append((headers, body))
            writer.write(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(receive, "127.0.0.1", 0)
    try:
        port = server.sockets[0].getsockname()[1]
        repo = AsyncMock()
        item = WebhookItem(uuid4(), uuid4(), f"http://127.0.0.1:{port}/hook", {"status": "succeeded"}, 1)
        repo.claim.return_value = item
        assert await WebhookSender(repo, allow_private=True).deliver_one()
        repo.finish.assert_awaited_once_with(item, None)
        headers, body = requests[0]
        assert str(item.id).encode() in headers and b'"status":"succeeded"' in body
    finally:
        server.close()
        await server.wait_closed()
