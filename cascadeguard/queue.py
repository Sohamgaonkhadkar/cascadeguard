import math
import re
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Protocol
from uuid import UUID, uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from .config import ConfigurationError, Settings
from .models import Backend, Message


@dataclass(frozen=True)
class QueueInfo:
    identity: str
    visibility_timeout: int


@dataclass(frozen=True)
class SentMessage:
    message_id: str
    request_id: str | None = None


@dataclass(frozen=True)
class Delivery:
    message_id: str
    body: str = field(repr=False)
    receipt: str = field(repr=False)
    receive_count: int
    sent_at: datetime | None = None
    first_received_at: datetime | None = None
    request_id: str | None = None


class Queue(Protocol):
    source: str

    def inspect(self) -> QueueInfo: ...
    def send(self, message: Message) -> SentMessage: ...
    def receive(self, deadline: float) -> Delivery | None: ...
    def delete(self, delivery: Delivery) -> str | None: ...


class QueueError(Exception):
    pass


def safe_error(error: Exception) -> str:
    """Return diagnostic codes without including request bodies, URLs or credentials."""
    if isinstance(error, ClientError):
        code = error.response.get("Error", {}).get("Code", "")
        if re.fullmatch(r"[\w.:-]{1,80}", code, re.ASCII):
            return f"AWS {code}"
    sqlstate = getattr(error, "sqlstate", None)
    if sqlstate:
        return f"{type(error).__name__} ({sqlstate})"
    return type(error).__name__


class LocalQueue:
    source = "local_queue"
    visibility_timeout = 4

    def __init__(self, conn, run_id: UUID):
        self.conn = conn
        self.run_id = run_id

    def inspect(self) -> QueueInfo:
        return QueueInfo("cascadeguard:local-queue", self.visibility_timeout)

    def send(self, message: Message) -> SentMessage:
        message_id = uuid4()
        self.conn.execute(
            "INSERT INTO cascadeguard.local_messages (message_id, run_id, body) VALUES (%s, %s, %s)",
            (message_id, self.run_id, message.model_dump_json()),
        )
        return SentMessage(str(message_id))

    def receive(self, deadline: float) -> Delivery | None:
        while (remaining := deadline - time.monotonic()) > 0:
            row = self.conn.execute(
                """UPDATE cascadeguard.local_messages
                   SET receipt_token = %s,
                       receive_count = receive_count + 1,
                       visible_at = clock_timestamp() + make_interval(secs => %s),
                       first_received_at = COALESCE(first_received_at, clock_timestamp())
                   WHERE message_id = (
                       SELECT message_id FROM cascadeguard.local_messages
                       WHERE run_id = %s AND visible_at <= clock_timestamp()
                       FOR UPDATE SKIP LOCKED
                   )
                   RETURNING message_id, body, receipt_token, receive_count, sent_at, first_received_at""",
                (uuid4(), self.visibility_timeout, self.run_id),
            ).fetchone()
            if row:
                return Delivery(
                    str(row["message_id"]), row["body"], str(row["receipt_token"]),
                    row["receive_count"], row["sent_at"], row["first_received_at"],
                )
            time.sleep(min(remaining, 0.1))
        return None

    def delete(self, delivery: Delivery) -> str | None:
        result = self.conn.execute(
            """DELETE FROM cascadeguard.local_messages
               WHERE run_id = %s AND message_id = %s AND receipt_token = %s
                 AND visible_at > clock_timestamp()""",
            (self.run_id, UUID(delivery.message_id), UUID(delivery.receipt)),
        )
        if result.rowcount != 1:
            raise QueueError("The local receipt expired or was superseded.")
        return None

    def cleanup(self) -> None:
        self.conn.execute("DELETE FROM cascadeguard.local_messages WHERE run_id = %s", (self.run_id,))


class SQSQueue:
    source = "aws_sqs"

    def __init__(self, settings: Settings, client=None):
        settings.validate_aws()
        self.queue_url = settings.queue_url
        if client is None:
            session = boto3.Session(profile_name=settings.aws_profile, region_name=settings.aws_region)
            client = session.client(
                "sqs",
                config=Config(
                    connect_timeout=2,
                    read_timeout=4,
                    retries={"total_max_attempts": 1},
                    ignore_configured_endpoint_urls=True,
                ),
            )
        self.client = client

    def inspect(self) -> QueueInfo:
        response = self.client.get_queue_attributes(
            QueueUrl=self.queue_url,
            AttributeNames=["QueueArn", "FifoQueue", "VisibilityTimeout", "RedrivePolicy"],
        )
        attributes = response["Attributes"]
        if attributes.get("FifoQueue") == "true" or attributes.get("RedrivePolicy"):
            raise ConfigurationError("Use a dedicated Standard queue with no redrive policy.")
        return QueueInfo(attributes["QueueArn"], int(attributes["VisibilityTimeout"]))

    def send(self, message: Message) -> SentMessage:
        response = self.client.send_message(QueueUrl=self.queue_url, MessageBody=message.model_dump_json())
        return SentMessage(response["MessageId"], request_id(response))

    def receive(self, deadline: float) -> Delivery | None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        response = self.client.receive_message(
            QueueUrl=self.queue_url,
            WaitTimeSeconds=min(2, math.floor(remaining)),
            MaxNumberOfMessages=1,
            MessageSystemAttributeNames=["ApproximateReceiveCount", "SentTimestamp", "ApproximateFirstReceiveTimestamp"],
        )
        if messages := response.get("Messages"):
            message = messages[0]
            attributes = message["Attributes"]
            return Delivery(
                message["MessageId"],
                message["Body"],
                message["ReceiptHandle"],
                int(attributes["ApproximateReceiveCount"]),
                from_milliseconds(attributes.get("SentTimestamp")),
                from_milliseconds(attributes.get("ApproximateFirstReceiveTimestamp")),
                request_id(response),
            )
        time.sleep(min(0.15, max(0, deadline - time.monotonic())))
        return None

    def delete(self, delivery: Delivery) -> str | None:
        response = self.client.delete_message(QueueUrl=self.queue_url, ReceiptHandle=delivery.receipt)
        return request_id(response)


def request_id(response: dict) -> str | None:
    return response.get("ResponseMetadata", {}).get("RequestId")


def from_milliseconds(value: str | None) -> datetime | None:
    return datetime.fromtimestamp(int(value) / 1000, UTC) if value is not None else None


def open_queue(settings: Settings, conn, run_id: UUID) -> LocalQueue | SQSQueue:
    if settings.backend is Backend.AWS:
        return SQSQueue(settings)
    return LocalQueue(conn, run_id)
