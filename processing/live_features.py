"""Revisable five-second features from a bounded live capture.

An emitted row describes observations received so far. It is never an
independent completeness certificate or a finalized healthy/affected label.
"""
from collections import defaultdict
import math

from processing.normalize import trace_edges

SERVICE_SCHEMA = ('run_id string, synthetic boolean, service string, start_ms long, '
                  'end_ms long, requests long, errors long, p95_ms double, '
                  'available_ms long, complete boolean, ready boolean, restart_delta long')
EDGE_SCHEMA = ('run_id string, synthetic boolean, source string, target string, '
               'start_ms long, end_ms long, calls long, errors long, p95_ms double, available_ms long')


def build_features(spans, observed_ms, width=5000):
    services, traces, edges = defaultdict(list), defaultdict(list), defaultdict(list)
    for row in spans:
        if row['available_ms'] > observed_ms:
            raise ValueError('Feature input was not yet available')
        traces[row['run_id'], row['trace_id']].append(row)
        end = (row['event_ns'] // (width * 1000000) + 1) * width
        if row['kind'] == 'SERVER' and end <= observed_ms:
            services[row['run_id'], row['synthetic'], row['service'], end].append(row)
    for trace in traces.values():
        for row in trace_edges(trace):
            end = (row['event_ns'] // (width * 1000000) + 1) * width
            if row['lineage_status'] == 'linked' and row['source'] != row['target'] and end <= observed_ms:
                edges[row['run_id'], row['synthetic'], row['source'], row['target'], end].append(row)

    def stats(rows, end):
        values = sorted(row['duration_ms'] for row in rows)
        return {'start_ms': end-width, 'end_ms': end, 'errors': sum(r['error'] for r in rows),
                'p95_ms': values[math.ceil(.95*len(values))-1],
                'available_ms': max(end, max(r['available_ms'] for r in rows))}
    service_rows = [dict(run_id=run, synthetic=synthetic, service=service,
                         requests=len(rows), complete=False, ready=None, restart_delta=None, **stats(rows, end))
                    for (run, synthetic, service, end), rows in sorted(services.items())]
    edge_rows = [dict(run_id=run, synthetic=synthetic, source=source, target=target,
                      calls=len(rows), **stats(rows, end))
                 for (run, synthetic, source, target, end), rows in sorted(edges.items())]
    return {'service_windows': service_rows, 'edge_windows': edge_rows}
