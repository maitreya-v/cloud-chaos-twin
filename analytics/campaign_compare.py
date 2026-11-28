"""Compare the six frozen 30-second methods on identical saved decisions."""
import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
from statistics import mean, median

from analytics.evaluate import evaluate

METHODS = {'no_additional', 'reverse_one_hop', 'reverse_reachable',
           'distance_weighted', 'temporal_risk', 'near_limit'}


def verify_evaluations(predictions, outcomes, calibration, outcome_calibration,
                       saved, root_target=None):
    if not saved:
        raise ValueError('No saved evaluations')
    rebuilt = [evaluate(p, outcomes, calibration, saved[0]['outcome_source'],
                        root_target, outcome_calibration, True) for p in predictions]
    if rebuilt != saved:
        raise ValueError('Saved evaluations do not reproduce from predictions and outcomes')


def summarize_evaluations(evaluations):
    if not evaluations:
        raise ValueError('No saved evaluations')
    provenance = {(e['run_id'], e['partition'], e['calibration_sha256'],
                   e['outcome_calibration_sha256'], e['outcome_unknown_policy']) for e in evaluations}
    if len(provenance) != 1 or next(iter(provenance))[-1] != 'observed-pending-v2':
        raise ValueError('Compare one run with one frozen observed-pending-v2 protocol')
    seen, groups = set(), {m: [] for m in METHODS}
    for e in evaluations:
        if e['cutoff_ms'] in seen:
            raise ValueError('Repeated decision cutoff')
        seen.add(e['cutoff_ms'])
        rows = [f for f in e['forecasts'] if f['horizon_ms'] == 30000]
        if len(rows) != 6 or {f['method'] for f in rows} != METHODS:
            raise ValueError('Each cutoff must contain all six 30-second methods')
        populations = {(f['eligible_count'], f['scorable_count'], tuple(sorted(f['censored'])),
                        tuple(sorted(f['actual_new']))) for f in rows}
        if len(populations) != 1:
            raise ValueError('Methods have different scoring populations or outcomes')
        for f in rows:
            groups[f['method']].append(f)
    result = []
    for method, rows in sorted(groups.items()):
        tp, fp, fn = (sum(f[k] for f in rows) for k in ('tp', 'fp', 'fn'))
        eligible = sum(f['eligible_count'] for f in rows)
        scorable = sum(f['scorable_count'] for f in rows)
        leads = [v for f in rows for v in f['signed_warning_ms'].values()]
        onsets = {(s, at) for f in rows for s, at in f['onset_ms'].items()}
        f1s = [f['f1'] for f in rows if f['f1'] is not None]
        result.append(dict(method=method, decisions=len(rows), tp=tp, fp=fp, fn=fn,
            precision=tp/(tp+fp) if tp+fp else (0.0 if fn else None),
            recall=tp/(tp+fn) if tp+fn else (0.0 if fp else None),
            micro_f1=2*tp/(2*tp+fp+fn) if 2*tp+fp+fn else None,
            mean_cutoff_f1=mean(f1s) if f1s else None,
            scorable_service_cutoffs=scorable, eligible_service_cutoffs=eligible,
            pooled_coverage=scorable/eligible if eligible else None,
            empty_empty_cutoffs=sum(f['empty_empty'] for f in rows),
            unscored_predictions=sum(len(f['unscored_predictions']) for f in rows),
            unique_scorable_service_onsets=len(onsets),
            positive_warning_count=sum(v > 0 for v in leads),
            late_warning_count=sum(v <= 0 for v in leads),
            signed_warning_ms=sorted(leads),
            median_signed_warning_ms=median(leads) if leads else None))
    return dict(run_id=evaluations[0]['run_id'], partition=evaluations[0]['partition'],
                methods=result, horizon_ms=30000, outcome_policy='observed-pending-v2',
                counting_unit='service/cutoff instances; overlapping horizons may count one onset repeatedly')


def build(directory, source_root):
    def load(path): return json.loads(path.read_text())
    plan = load(directory/'near-limit-plan.json')
    receipt = load(directory/'receipt.json')
    if not receipt['passed'] or receipt['restoration_errors']:
        raise ValueError('Campaign must pass and restore before comparison')
    if plan['split'] != receipt['split'] or plan['score_threshold'] != .8 or plan['horizon_ms'] != 30000:
        raise ValueError('Campaign differs from frozen near-limit protocol')
    for name, expected in plan['implementation_sha256'].items():
        if hashlib.sha256((source_root/name).read_bytes()).hexdigest() != expected:
            raise ValueError('Frozen implementation changed: '+name)
    frozen_at = dt.datetime.fromisoformat(plan['frozen_utc']).timestamp()
    calibration = load(directory/'calibration.frozen.json')
    runs, hashes = [], {}
    for run in ([] if plan.get('test_only_retry') else plan['split']['validation'])+plan['split']['test']:
        folder = directory/'runs'/run
        capture = load(folder/'receipt.json')
        if not capture['passed'] or dt.datetime.fromisoformat(capture['started_at'].replace('Z', '+00:00')).timestamp() <= frozen_at:
            raise ValueError('Held-out capture failed or started before freeze')
        path = folder/'near-limit-evaluations.v2.json'
        saved = load(path)
        predictions = [json.loads(line) for line in (folder/'prospective-decisions.jsonl').read_text().splitlines()]
        verify_evaluations(predictions, load(folder/'reference-service-windows.reviewed.json'),
                           calibration['native'], calibration['independent_reference'], saved,
                           'productcatalogservice')
        result = summarize_evaluations(saved)
        if result['run_id'] != run or result['partition'] != ('test' if run in plan['split']['test'] else 'validation'):
            raise ValueError('Evaluation run or partition differs from plan')
        hashes[str(path.relative_to(directory))] = hashlib.sha256(path.read_bytes()).hexdigest()
        runs.append(result)
    return dict(schema_version='1.0', plan=plan, runs=runs, evaluation_sha256=hashes,
                evaluations_reproduced_from_saved_predictions_and_outcomes=True,
                note='Validation and test results remain separate. Test-only campaigns retain the prior validation by hash and score only new tests. Signed warnings use actual emission times.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaign', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    result = build(args.campaign, Path(__file__).resolve().parents[1])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x') as out:
        json.dump(result, out, indent=2, sort_keys=True)
        out.write('\n')
    print(args.output)


if __name__ == '__main__':
    main()
