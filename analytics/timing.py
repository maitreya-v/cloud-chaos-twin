"""Cutoff-only robust trend projection with explicit health-confirmation timing.

Scores are projections, not probabilities. Settings and optional timing offset
must be frozen using development/validation runs before a reserved trial.
"""
from collections import defaultdict
from math import floor, isfinite
from statistics import median
import time

from analytics.health import latest, validate_windows
from ingestion.contract import digest


def health_binding(calibration):
    return digest({k:calibration[k] for k in ('width_ms','min_requests','min_windows',
        'error_limit','latency_limits_ms','calibration_sha256')})


def specification(calibration,history_windows=3,min_ratio=.6,min_slope_per_second=.001,
                  max_residual=.15,eta_offset_ms=0):
    if type(history_windows) is not int or history_windows not in (2,3,4,5) or not 0<=min_ratio<1 or not 0<min_slope_per_second<=1:
        raise ValueError('Invalid trend projection settings')
    if not 0<=max_residual<=1 or not isfinite(eta_offset_ms) or abs(eta_offset_ms)>calibration['width_ms']:
        raise ValueError('Invalid residual or training-only timing correction')
    return {'schema_version':'1.0','method':'trend_eta','history_windows':history_windows,
        'min_ratio':min_ratio,'min_slope_per_second':min_slope_per_second,
        'max_residual':max_residual,'eta_offset_ms':eta_offset_ms,
        'health_binding_sha256':health_binding(calibration),
        'interpretation':'Theil-Sen latency trend, strict threshold crossing and two-window confirmation; not a probability'}


def project(windows,run,service,cutoff,calibration,model):
    if model['health_binding_sha256']!=health_binding(calibration):raise ValueError('Timing model health calibration differs')
    width=calibration['width_ms'];end=cutoff//width*width;count=model['history_windows']
    index={(r['service'],r['end_ms']):r for r in latest(windows,cutoff) if r['run_id']==run}
    rows=[index.get((service,at)) for at in range(end-(count-1)*width,end+1,width)]
    limit=calibration['latency_limits_ms'].get(service)
    if not limit:return None
    for row in rows:
        if (not row or not row['complete'] or row['ready'] is not True or row['restart_delta']!=0
            or row['requests'] is None or row['requests']<calibration['min_requests']
            or row['errors'] is None or row['errors']/row['requests']>=calibration['error_limit']
            or row['p95_ms'] is None or not isfinite(row['p95_ms'])):return None
    points=[((r['end_ms']-end)/1000,r['p95_ms']/limit) for r in rows]
    current=points[-1][1]
    if not model['min_ratio']<=current<1:return None
    slopes=[(b[1]-a[1])/(b[0]-a[0]) for i,a in enumerate(points) for b in points[i+1:]]
    slope=median(slopes)
    if slope<model['min_slope_per_second']:return None
    intercept=median(y-slope*x for x,y in points)
    residual=max(abs(y-(intercept+slope*x)) for x,y in points)
    if residual>model['max_residual'] or not 0<=intercept<1:return None
    crossing=end+(1-intercept)/slope*1000
    # The rule breaches strictly above its limit, then needs a second breach.
    first_breach_end=(floor(crossing/width+1e-9)+1)*width
    confirmation=first_breach_end+width+model['eta_offset_ms']
    eta=round(confirmation-cutoff)
    if eta<=0:return None
    return {'eta_ms':eta,'projected_confirmed_onset_ms':cutoff+eta,'current_ratio':current,
        'slope_per_second':slope,'max_fit_residual':residual,
        'input_sha256':digest(rows),'latest_source_available_ms':max(r['available_ms'] for r in rows)}


def add_forecasts(prediction,windows,calibration,model,horizons=(10000,30000,60000)):
    if prediction['calibration_sha256']!=digest(calibration):raise ValueError('Prediction calibration differs')
    validated=specification(calibration,**{k:model[k] for k in ('history_windows','min_ratio',
        'min_slope_per_second','max_residual','eta_offset_ms')})
    if any(model.get(k)!=v for k,v in validated.items()):raise ValueError('Invalid frozen timing model')
    validate_windows(windows,calibration['width_ms'])
    if any(f['method']=='trend_eta' for f in prediction['forecasts']):raise ValueError('Timing method already present')
    details={}
    for service in prediction['eligible']:
        value=project(windows,prediction['run_id'],service,prediction['cutoff_ms'],calibration,model)
        if value:details[service]=value
    result=dict(prediction,forecasts=[dict(f) for f in prediction['forecasts']],
        timing_model_sha256=digest(model),timing_projection_details=details)
    for horizon in sorted(set(horizons)):
        if type(horizon) is not int or horizon<=0 or horizon%calibration['width_ms']:
            raise ValueError('Invalid forecast horizon')
        selected={s:d['eta_ms'] for s,d in details.items() if d['eta_ms']<=horizon}
        result['forecasts'].append({'method':'trend_eta','horizon_ms':horizon,
            'predicted_new':sorted(selected),'scores':{s:1-eta/horizon for s,eta in selected.items()},
            'score_threshold':0.,'predicted_total_affected':len(prediction['already_affected'])+len(selected),
            'predicted_total_fraction':(len(prediction['already_affected'])+len(selected))/len(prediction['services']),
            'estimated_time_to_impact_ms':selected,'eta_origin_ms':prediction['cutoff_ms']})
    # Retain actual execution time. Never label a historical replay as live.
    result['emitted_at_ms']=time.time_ns()//1000000
    return result
