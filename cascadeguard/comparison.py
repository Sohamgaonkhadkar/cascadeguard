from .models import Comparison, Report


def compare(left: Report, right: Report) -> Comparison:
    left_amounts = left.verdict.observed_amounts_minor
    right_amounts = right.verdict.observed_amounts_minor
    delta = None
    if left_amounts is not None and right_amounts is not None:
        delta = {
            currency: right_amounts.get(currency, 0) - left_amounts.get(currency, 0)
            for currency in sorted(left_amounts.keys() | right_amounts.keys())
        }
    return Comparison(
        left=left.summary, right=right.summary, left_verdict=left.verdict,
        right_verdict=right.verdict, observed_delta_minor=delta,
    )
