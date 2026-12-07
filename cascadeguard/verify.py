from uuid import UUID

from .models import Effect, FaultEvidence, Operation, Status, Verdict

ISSUE_REASONS = {
    "queue_busy": "Another supervisor holds the queue lease.",
    "queue_configuration": "The queue or timing configuration prevented the experiment.",
    "checkpoint_timeout": "The worker did not signal its post-commit checkpoint before the deadline.",
    "worker_exited_before_checkpoint": "The first worker exited before reaching the post-commit checkpoint.",
    "replacement_timeout": "The replacement exceeded its recovery deadline.",
    "replacement_error": "The replacement exited with a processing error.",
    "interrupted": "The operator interrupted the experiment.",
    "experiment_error": "An experiment operation failed before the evidence was complete.",
}


def evaluate(
    run_id: UUID, expected: Operation, effects: list[Effect] | None, fault: FaultEvidence,
) -> Verdict:
    amounts = None
    if effects is not None:
        amounts = {}
        for effect in effects:
            amounts[effect.currency] = amounts.get(effect.currency, 0) + effect.amount_minor

    def result(status: Status, code: str, reason: str) -> Verdict:
        return Verdict(
            run_id=run_id, status=status, reason_code=code, reason=reason, expected=expected,
            observed_amounts_minor=amounts, effect_count=None if effects is None else len(effects),
        )

    if effects is None:
        return result(Status.INCONCLUSIVE, "ledger_unreadable", "The independent ledger read failed.")
    if any(effect.operation_id != expected.operation_id for effect in effects):
        return result(Status.FAIL, "wrong_operation", "The run wrote an unexpected operation ID to the ledger.")
    if len(effects) > 1:
        return result(Status.FAIL, "duplicate_effect", "More than one durable ledger row matched the operation.")
    if effects and effects[0].customer_id != expected.customer_id:
        return result(Status.FAIL, "wrong_customer", "The ledger entry belongs to a different customer.")
    if effects and effects[0].currency != expected.currency:
        return result(Status.FAIL, "wrong_currency", "The ledger currency differs from the expected currency.")
    if effects and effects[0].amount_minor != expected.amount_minor:
        return result(Status.FAIL, "wrong_amount", "The durable amount differs from the expected amount.")
    if not effects and fault.replacement_acknowledged:
        return result(Status.FAIL, "missing_effect", "The replacement acknowledged the message with no ledger row.")

    if fault.issue:
        reason = ISSUE_REASONS.get(fault.issue, "An experiment error left the evidence incomplete.")
        return result(Status.INCONCLUSIVE, fault.issue, reason)

    evidence = (
        ("checkpoint_missing", fault.checkpoint_received, "The post-commit checkpoint was not confirmed."),
        ("crash_unconfirmed", fault.worker_exit_confirmed, "The first worker's forced exit was not confirmed."),
        ("first_transaction_unverified", fault.first_transaction_verified, "The first transaction could not be verified."),
        ("redelivery_unconfirmed", fault.redelivery_confirmed, "A matching redelivery after the worker exit was not verified."),
        ("acknowledgment_unconfirmed", fault.replacement_acknowledged, "The replacement's acknowledgment was not recorded."),
        ("observation_incomplete", fault.observation_completed, "The bounded observation window did not complete."),
    )
    for code, confirmed, reason in evidence:
        if not confirmed:
            return result(Status.INCONCLUSIVE, code, reason)
    return result(Status.PASS, "expected_effect", "The verified crash and redelivery left one matching ledger row.")
