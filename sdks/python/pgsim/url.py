"""PostgreSQL connection URL rewriting helpers."""

from __future__ import annotations

from .types import DEFAULT_POSTGRES_PORT, HostPort, PostgresEndpoint

__all__ = [
    "DEFAULT_POSTGRES_PORT",
    "parse_host_port",
    "rewrite_endpoint_with_app_name",
]


def parse_host_port(addr: str) -> tuple[str, int]:
    """Parse an IPv4/hostname ``host:port`` or bracketed IPv6 ``[host]:port`` string."""
    parsed = HostPort.parse(addr)
    return parsed.host, parsed.port


def rewrite_endpoint_with_app_name(url: str, host: str, port: int, app_name: str) -> str:
    """Rewrite a ``postgres://`` or ``postgresql://`` URL to target ``host:port`` and ``app_name``.

    Preserves the URL scheme, userinfo (including percent-encoded passwords), path/database,
    all existing query parameters other than ``application_name``, and any trailing ``#fragment``.
    """
    endpoint = PostgresEndpoint.parse(url)
    target = HostPort(host=host, port=port)
    return endpoint.with_target(target, app_name).to_url()
