from uuid import uuid4

import pytest

from cascadeguard.models import Effect, FaultEvidence, Operation, Status
from cascadeguard.verify import evaluate


@pytest.fixture
def expected():
    return Operation(operation_id=uuid4(), customer_id="one", amount_minor=50_000, currency="INR")


@pytest.fixture
def completed_fault():
    return FaultEvidence(
        checkpoint_received=True, worker_exit_confirmed=True, first_transaction_verified=True,
        redelivery_confirmed=True, replacement_acknowledged=True, observation_completed=True,
    )


def effect(expected, effect_id=1, **changes):
    return Effect(
        **(expected.model_dump() | changes), effect_id=effect_id, attempt_id=uuid4(),
    )


def test_correct_effect_requires_complete_fault(expected, completed_fault):
    assert evaluate(uuid4(), expected, [effect(expected)], completed_fault).status is Status.PASS
    verdict = evaluate(uuid4(), expected, [effect(expected)], FaultEvidence(issue="checkpoint_timeout"))
    assert verdict.status is Status.INCONCLUSIVE
    assert verdict.reason_code == "checkpoint_timeout"


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("customer_id", "another", "wrong_customer"), ("amount_minor", 49_999, "wrong_amount"),
        ("currency", "USD", "wrong_currency"), ("operation_id", uuid4(), "wrong_operation"),
    ],
)
def test_assertion_uses_business_identity_and_values(expected, field, value, reason):
    verdict = evaluate(uuid4(), expected, [effect(expected, **{field: value})], FaultEvidence())
    assert verdict.status is Status.FAIL
    assert verdict.reason_code == reason


def test_two_effects_fail_even_if_their_sum_matches(expected, completed_fault):
    duplicates = [effect(expected, n, amount_minor=25_000) for n in (1, 2)]
    verdict = evaluate(uuid4(), expected, duplicates, completed_fault)
    assert verdict.status is Status.FAIL
    assert verdict.reason_code == "duplicate_effect"
    assert verdict.observed_amounts_minor == {"INR": 50_000}


def test_zero_effects_need_a_completed_acknowledgment(expected, completed_fault):
    assert evaluate(uuid4(), expected, [], FaultEvidence()).status is Status.INCONCLUSIVE
    verdict = evaluate(uuid4(), expected, [], completed_fault)
    assert verdict.status is Status.FAIL
    assert verdict.reason_code == "missing_effect"
    assert verdict.observed_amounts_minor == {}


def test_read_failure_is_distinct_from_zero_effects(expected, completed_fault):
    verdict = evaluate(uuid4(), expected, None, completed_fault)
    assert verdict.status is Status.INCONCLUSIVE
    assert verdict.reason_code == "ledger_unreadable"
    assert verdict.effect_count is None
    assert verdict.observed_amounts_minor is None


def test_unconfirmed_redelivery_cannot_pass(expected, completed_fault):
    completed_fault.redelivery_confirmed = False
    verdict = evaluate(uuid4(), expected, [effect(expected)], completed_fault)
    assert verdict.status is Status.INCONCLUSIVE
    assert verdict.reason_code == "redelivery_unconfirmed"
