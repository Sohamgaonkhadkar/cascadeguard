import os
import re
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from .models import Backend


class ConfigurationError(Exception):
    pass


@dataclass(frozen=True)
class Settings:
    writer_dsn: str = field(repr=False)
    reader_dsn: str = field(repr=False)
    backend: Backend = Backend.LOCAL
    aws_region: str | None = None
    aws_profile: str | None = field(default=None, repr=False)
    queue_url: str | None = field(default=None, repr=False)

    @classmethod
    def from_env(cls, backend: Backend = Backend.LOCAL) -> "Settings":
        settings = cls(
            writer_dsn=os.getenv("CASCADEGUARD_DSN", ""),
            reader_dsn=reader_dsn_from_env(),
            backend=backend,
            aws_region=os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION"),
            aws_profile=os.getenv("AWS_PROFILE") or None,
            queue_url=os.getenv("CASCADEGUARD_QUEUE_URL"),
        )
        if not settings.writer_dsn:
            raise ConfigurationError("Set CASCADEGUARD_DSN for the supervisor and workers.")
        if backend is Backend.AWS:
            settings.validate_aws()
        return settings

    def validate_aws(self) -> None:
        if not self.aws_region or not self.queue_url:
            raise ConfigurationError("Set AWS_REGION and CASCADEGUARD_QUEUE_URL for the dedicated queue.")
        if not re.fullmatch(r"[a-z]{2}(?:-[a-z0-9]+)+-\d+", self.aws_region):
            raise ConfigurationError("AWS_REGION must be an AWS region identifier.")
        url = urlsplit(self.queue_url)
        suffix = "amazonaws.com.cn" if self.aws_region.startswith("cn-") else "amazonaws.com"
        if (
            url.scheme != "https"
            or url.netloc != f"sqs.{self.aws_region}.{suffix}"
            or not re.fullmatch(r"/\d{12}/[A-Za-z0-9_-]{1,80}", url.path)
            or url.query
            or url.fragment
        ):
            raise ConfigurationError("Use the dedicated Standard queue's HTTPS URL in AWS_REGION.")


def reader_dsn_from_env() -> str:
    dsn = os.getenv("CASCADEGUARD_READER_DSN")
    if not dsn:
        raise ConfigurationError("Set CASCADEGUARD_READER_DSN for the read-only PostgreSQL role.")
    return dsn
