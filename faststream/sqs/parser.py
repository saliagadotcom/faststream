import base64
import re
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from faststream.message import decode_message
from faststream.sqs.message import SQSBatchMessage, SQSMessage, SQSRawMessage

if TYPE_CHECKING:
    from types_aiobotocore_sqs.type_defs import (
        MessageAttributeValueOutputTypeDef,
        MessageAttributeValueTypeDef,
    )

    from faststream._internal.basic_types import DecodedMessage
    from faststream.message import StreamMessage

CONTENT_TYPE = "content-type"
CORRELATION_ID = "correlation_id"
REPLY_TO = "reply_to"
BODY_ENCODING = "faststream-body-encoding"

# The limit AWS enforces; moto does not, so it is checked before sending.
MAX_ATTRIBUTES = 10

_BASE64 = "base64"
_EMPTY = "empty"
_EMPTY_PLACEHOLDER = "-"
# What strict UTF-8 decoding can produce that SQS refuses in a body: control
# characters other than tab, line feed and carriage return, and U+FFFE, U+FFFF.
_NOT_SQS_TEXT = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]")


def encode_body(data: bytes) -> tuple[str, str | None]:
    """The message body SQS accepts, and the encoding marker it needs, if any."""
    if not data:
        return _EMPTY_PLACEHOLDER, _EMPTY
    try:
        text = data.decode()
    except UnicodeDecodeError:
        pass
    else:
        if not _NOT_SQS_TEXT.search(text):
            return text, None
    return base64.b64encode(data).decode(), _BASE64


def decode_body(body: str, encoding: str | None) -> bytes:
    """The bytes `encode_body` encoded."""
    if encoding == _EMPTY:
        return b""
    if encoding == _BASE64:
        return base64.b64decode(body)
    return body.encode()


def _encode_attribute(name: str, value: Any) -> "MessageAttributeValueTypeDef":
    if isinstance(value, str):
        if not value:
            msg = f"Header {name!r} is empty; SQS refuses an empty attribute value."
            raise ValueError(msg)
        return {"DataType": "String", "StringValue": value}
    if isinstance(value, bytes | bytearray):
        return {"DataType": "Binary", "BinaryValue": bytes(value)}
    if isinstance(value, int | float) and not isinstance(value, bool):
        return {"DataType": "Number", "StringValue": str(value)}
    msg = (
        f"Header {name!r} is a {type(value).__name__}; "
        "SQS attributes are str, bytes, int or float."
    )
    raise TypeError(msg)


def encode_attributes(
    headers: Mapping[str, Any] | None,
    *,
    content_type: str | None,
    correlation_id: str | None,
    reply_to: str,
    body_encoding: str | None,
) -> dict[str, "MessageAttributeValueTypeDef"]:
    """The message attributes for the headers and FastStream's metadata.

    Raises:
        ValueError: the message would carry more attributes than SQS allows, or a header
            is an empty string.
        TypeError: a header value has no SQS attribute type.
    """
    attributes = {
        name: _encode_attribute(name, value) for name, value in (headers or {}).items()
    }
    for name, value in (
        (CONTENT_TYPE, content_type),
        (CORRELATION_ID, correlation_id),
        (REPLY_TO, reply_to),
        (BODY_ENCODING, body_encoding),
    ):
        if value:
            attributes[name] = {"DataType": "String", "StringValue": value}
    if len(attributes) > MAX_ATTRIBUTES:
        msg = (
            f"An SQS message carries at most {MAX_ATTRIBUTES} attributes, and this "
            f"one needs {len(attributes)}: {sorted(attributes)}. Each header is one, "
            f"and so are {CONTENT_TYPE}, {CORRELATION_ID}, {REPLY_TO} and "
            f"{BODY_ENCODING} when set."
        )
        raise ValueError(msg)
    return attributes


def _decode_attribute(value: "MessageAttributeValueOutputTypeDef") -> Any:
    data_type = value["DataType"]
    if data_type.startswith("Binary"):
        return value.get("BinaryValue", b"")
    text = value.get("StringValue", "")
    if data_type.startswith("Number"):
        try:
            return int(text)
        except ValueError:
            return float(text)
    return text


class SQSParser:
    """Turns received messages into FastStream messages."""

    __slots__ = ()

    @staticmethod
    def _headers(raw: SQSRawMessage) -> tuple[dict[str, Any], bytes]:
        attributes = raw.message.get("MessageAttributes", {})
        headers = {
            name: _decode_attribute(value)
            for name, value in attributes.items()
            if name != BODY_ENCODING
        }
        marker = attributes.get(BODY_ENCODING)
        encoding = marker.get("StringValue") if marker is not None else None
        return headers, decode_body(raw.message.get("Body", ""), encoding)

    async def parse_message(self, raw: SQSRawMessage) -> SQSMessage:
        """One received message."""
        headers, body = self._headers(raw)
        return SQSMessage(
            raw_message=raw,
            body=body,
            headers=headers,
            reply_to=headers.get(REPLY_TO, ""),
            content_type=headers.get(CONTENT_TYPE),
            correlation_id=headers.get(CORRELATION_ID),
            message_id=raw.message_id or None,
        )

    async def decode_message(  # ruff: ignore[no-self-use]
        self,
        msg: "StreamMessage[Any]",
    ) -> "DecodedMessage":
        """The body of one message, by its content type."""
        return decode_message(msg)

    async def parse_batch(self, raw: list[SQSRawMessage]) -> SQSBatchMessage:
        """Messages received together, as one message with a list body."""
        parsed = [self._headers(m) for m in raw]
        batch_headers = [headers for headers, _ in parsed]
        headers: dict[str, Any] = batch_headers[0] if batch_headers else {}
        return SQSBatchMessage(
            raw_message=raw,
            body=[body for _, body in parsed],
            headers=headers,
            batch_headers=batch_headers,
            reply_to=headers.get(REPLY_TO, ""),
            content_type=headers.get(CONTENT_TYPE),
            correlation_id=headers.get(CORRELATION_ID),
            message_id="-".join(m.message_id for m in raw[:1] + raw[-1:]) or None,
        )

    async def decode_batch(
        self, msg: "StreamMessage[list[SQSRawMessage]]"
    ) -> list["DecodedMessage"]:
        """The bodies of a batch, each by its own content type."""
        return [decode_message(await self.parse_message(m)) for m in msg.raw_message]
