"""Development regression gates for production-file forecasts; not a held-out release assessment."""
import math


def validate(error, regret, scope):
    if scope != 'output-schema-and-metadata-v1':
        raise RuntimeError('A production-schema forecast is required')
    if not math.isfinite(error) or error < 0 or error > .20:
        raise RuntimeError(f'Production-file prediction error exceeds 20%: {error}')
    if regret is not None and (not math.isfinite(regret) or regret < 0 or regret > .10):
        raise RuntimeError(f'Complete-space regret exceeds 10%: {regret}')


def components(predicted, actual, keys):
    return {key: dict(predicted=predicted[key], actual=actual[key],
                      absolute_error=abs(predicted[key] - actual[key]),
                      relative_error=abs(predicted[key] - actual[key]) / actual[key] if actual[key] else None)
            for key in keys}
