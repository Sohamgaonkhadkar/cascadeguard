import time
from uuid import uuid4

import boto3
import pytest
from botocore.stub import Stubber

from cascadeguard.config import ConfigurationError, Settings
from cascadeguard.models import Backend, Message, Operation
from cascadeguard.queue import SQSQueue


QUEUE_URL = "https://sqs.ap-south-1.amazonaws.com/123456789012/cascadeguard-demo"


def settings(url=QUEUE_URL):
    return Settings("", "", Backend.AWS, aws_region="ap-south-1", queue_url=url)


def test_sqs_adapter_maps_the_standard_queue_contract(monkeypatch, tmp_path):
    for name in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    client = boto3.client(
        "sqs", region_name="ap-south-1", aws_access_key_id="stub-key", aws_secret_access_key="stub-secret",
    )
    message = Message(
        run_id=uuid4(),
        operation=Operation(operation_id=uuid4(), customer_id="c", amount_minor=50_000, currency="INR"),
    )
    body = message.model_dump_json()
    with Stubber(client) as stub:
        stub.add_response(
            "get_queue_attributes",
            {"Attributes": {"QueueArn": "arn:aws:sqs:ap-south-1:123456789012:cascadeguard-demo", "VisibilityTimeout": "30"}},
            {"QueueUrl": QUEUE_URL, "AttributeNames": ["QueueArn", "FifoQueue", "VisibilityTimeout", "RedrivePolicy"]},
        )
        stub.add_response(
            "send_message", {"MessageId": "mid", "ResponseMetadata": {"RequestId": "send-req"}},
            {"QueueUrl": QUEUE_URL, "MessageBody": body},
        )
        stub.add_response(
            "receive_message",
            {"Messages": [
                {"MessageId": "mid", "ReceiptHandle": "receipt-2", "Body": body,
                 "Attributes": {"ApproximateReceiveCount": "2", "SentTimestamp": "1760000000000",
                                "ApproximateFirstReceiveTimestamp": "1760000000100"}},
            ], "ResponseMetadata": {"RequestId": "receive-req"}},
            {
                "QueueUrl": QUEUE_URL, "WaitTimeSeconds": 2, "MaxNumberOfMessages": 1,
                "MessageSystemAttributeNames": [
                    "ApproximateReceiveCount", "SentTimestamp", "ApproximateFirstReceiveTimestamp",
                ],
            },
        )
        stub.add_response(
            "delete_message", {"ResponseMetadata": {"RequestId": "delete-req"}},
            {"QueueUrl": QUEUE_URL, "ReceiptHandle": "receipt-2"},
        )
        queue = SQSQueue(settings(), client)
        assert queue.inspect().visibility_timeout == 30
        sent = queue.send(message)
        assert sent.request_id == "send-req"
        delivery = queue.receive(time.monotonic() + 5)
        assert delivery.message_id == sent.message_id
        assert delivery.receive_count == 2
        assert delivery.sent_at.timestamp() == 1760000000
        assert delivery.first_received_at > delivery.sent_at
        assert delivery.request_id == "receive-req"
        assert "receipt-2" not in repr(delivery)
        assert queue.delete(delivery) == "delete-req"
        stub.assert_no_pending_responses()


@pytest.mark.parametrize("url", [QUEUE_URL + ".fifo", QUEUE_URL + "?x=y", "http://127.0.0.1:4566/queue"])
def test_sqs_backend_requires_a_real_aws_standard_url(url):
    with pytest.raises(ConfigurationError):
        settings(url).validate_aws()
