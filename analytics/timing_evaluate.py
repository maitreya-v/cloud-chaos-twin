"""Time-to-confirmed-health-impact error, alongside unchanged set scoring."""
from math import isfinite
from statistics import mean

from analytics.evaluate import evaluate


def evaluate_timed(prediction,outcomes,calibration,outcome_source,root_target=None,
                   outcome_calibration=None,allow_observed_pending=True):
    result=evaluate(prediction,outcomes,calibration,outcome_source,root_target,
                    outcome_calibration,allow_observed_pending)
    specs={(f['method'],f['horizon_ms']):f for f in prediction['forecasts']}
    for score in result['forecasts']:
        forecast=specs[score['method'],score['horizon_ms']]
        estimates=forecast.get('estimated_time_to_impact_ms')
        if estimates is None:continue
        if not isinstance(estimates,dict) or set(estimates)!=set(forecast['predicted_new']):
            raise ValueError('Provide one timing estimate per predicted service')
        if forecast.get('eta_origin_ms')!=prediction['cutoff_ms']:raise ValueError('ETA origin differs from cutoff')
        if any(isinstance(v,bool) or not isinstance(v,(int,float)) or not isfinite(v) or not 0<v<=forecast['horizon_ms'] for v in estimates.values()):
            raise ValueError('Timing estimate outside forecast horizon')
        errors={s:abs((onset-prediction['cutoff_ms'])-estimates[s]) for s,onset in score['onset_ms'].items() if s in estimates}
        score.update(time_to_impact_mae_ms=mean(errors.values()) if errors else None,
            time_to_impact_errors_ms=errors,scored_timing_pairs=len(errors),
            timing_origin='prediction cutoff; warning lead separately uses actual emission',
            missing_estimate_for_actual=sorted(set(score['actual_new'])-set(estimates)))
    return result
