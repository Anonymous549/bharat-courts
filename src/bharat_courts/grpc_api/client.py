"""Client-side helpers for connecting to the mTLS-protected gRPC API."""

from __future__ import annotations

from pathlib import Path

import grpc

from bharat_courts.grpc_api.limits import MAX_REQUEST_BYTES, MAX_RESPONSE_BYTES


def _read_pem(value: str | Path | bytes, label: str) -> bytes:
    if isinstance(value, bytes):
        content = value
    else:
        try:
            content = Path(value).expanduser().read_bytes()
        except OSError as exc:
            raise ValueError(f"Unable to read {label} file: {value}") from exc
    if not content:
        raise ValueError(f"{label} is empty")
    return content


def secure_channel(
    target: str,
    *,
    root_certificate: str | Path | bytes,
    client_certificate: str | Path | bytes,
    client_key: str | Path | bytes,
) -> grpc.aio.Channel:
    """Create an async mTLS channel; server verification is always enabled."""
    if not target or any(char.isspace() for char in target):
        raise ValueError("target must be a non-empty gRPC address")
    credentials = grpc.ssl_channel_credentials(
        root_certificates=_read_pem(root_certificate, "root certificate"),
        private_key=_read_pem(client_key, "client private key"),
        certificate_chain=_read_pem(client_certificate, "client certificate"),
    )
    return grpc.aio.secure_channel(
        target,
        credentials,
        options=[
            ("grpc.max_send_message_length", MAX_REQUEST_BYTES),
            ("grpc.max_receive_message_length", MAX_RESPONSE_BYTES),
        ],
    )
