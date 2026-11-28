#!/usr/bin/env python3
"""Run one bounded shipping trial and restore its temporary admission extension."""
import argparse
import copy
import json
from pathlib import Path
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import cct10_pilot as pilot
from scripts.validate_cct10 import phase_latency

POLICY = 'cct-networkchaos-scope'
SHIPPING = " || (object.metadata.name == 'cct-shipping-delay' && object.spec.selector.labelSelectors.app == 'shippingservice')"


def expanded_policy(current):
    desired = json.loads((ROOT/'infra/chaos-mesh/admission-policy.json').read_text())['items'][0]['spec']
    old = copy.deepcopy(desired['validations'])
    old[3]['expression'] = old[3]['expression'].replace(SHIPPING, '')
    old[3]['message'] = 'Use the approved productcatalog pilot name/selector or isolated runtime canary.'
    constraints = current['matchConstraints']
    if (current['validations'] not in (old, desired['validations']) or
            current['failurePolicy'] != 'Fail' or current['matchConditions'] != desired['matchConditions'] or
            constraints['resourceRules'] != desired['matchConstraints']['resourceRules'] or
            constraints.get('namespaceSelector') or constraints.get('objectSelector') or
            constraints.get('matchPolicy', 'Equivalent') != 'Equivalent'):
        raise ValueError('Admission policy changed outside the reviewed scope')
    result = copy.deepcopy(current)
    result['validations'] = desired['validations']
    return result


def admission_checks(run):
    good = pilot.fault_manifest(run, 'shippingservice')
    # Admission policy updates are observed asynchronously by the API server.
    # Require the new allowance to become effective before checking variants.
    for attempt in range(10):
        try:
            pilot.kube(['create', '--dry-run=server', '-f', '-'], good)
            break
        except RuntimeError as exc:
            if POLICY not in str(exc) or 'denied' not in str(exc).lower() or attempt == 9:
                raise
            time.sleep(1)
    checks = [('shipping allowed', good, True), ('catalog allowed', pilot.fault_manifest(run), True)]
    variants = [
        ('other target', ('selector', 'labelSelectors', 'app'), 'paymentservice'),
        ('other namespace selector', ('selector', 'namespaces'), ['default']),
        ('all pods', ('mode',), 'all'),
        ('packet loss', ('action',), 'loss'),
        ('duration too long', ('duration',), '61s'),
        ('zero duration', ('duration',), '0s'),
        ('delay too large', ('delay', 'latency'), '501ms'),
        ('jitter too large', ('delay', 'jitter'), '101ms'),
        ('correlated delay', ('delay', 'correlation'), '1'),
        ('incoming delay', ('direction',), 'from'),
        ('remote target', ('remoteCluster',), 'another-cluster'),
        ('external target', ('externalTargets',), ['example.invalid']),
    ]
    for name, path, value in variants:
        obj = copy.deepcopy(good)
        node = obj['spec']
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value
        checks.append((name, obj, False))
    wrong_name = copy.deepcopy(good)
    wrong_name['metadata']['name'] = 'cct-unapproved-delay'
    checks.append(('other resource name', wrong_name, False))
    results = []
    for name, obj, expected in checks:
        try:
            pilot.kube(['create', '--dry-run=server', '-f', '-'], obj)
            admitted = True
        except RuntimeError as exc:
            # An authentication, transport or schema error is not proof that
            # the admission policy rejected the unsafe variant.
            if POLICY not in str(exc) or 'denied' not in str(exc).lower():
                raise
            admitted = False
        results.append({'case': name, 'expected_admitted': expected, 'admitted': admitted})
        if admitted != expected:
            raise ValueError('Unexpected admission result: '+name)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    args = parser.parse_args()
    if not re.fullmatch(r'cct-probe-[a-z0-9-]{1,45}', args.run_id):
        raise ValueError('Use a unique cct-probe-* DNS label')
    folder = ROOT/'outputs/shipping'/args.run_id
    folder.mkdir(parents=True, exist_ok=False)
    receipt = {'run_id': args.run_id, 'passed': False, 'started_at': pilot.utc(),
               'policy_restoration_errors': [], 'target_service': 'shippingservice'}
    original = proposed = None
    changed = False
    try:
        if pilot.kjson(['get', 'networkchaos', '-A', '-o', 'json'])['items']:
            raise ValueError('Another fault is active')
        pods = pilot.kjson(['-n', 'cct-app', 'get', 'pods', '-o', 'json'])['items']
        if len(pods) != 11 or any(len(p['spec']['containers']) != 1 for p in pods):
            raise ValueError('Application must be restored before the shipping trial')
        obj = pilot.kjson(['get', 'validatingadmissionpolicy', POLICY, '-o', 'json'])
        original = obj['spec']
        proposed = expanded_policy(original)
        pilot.save(folder/'admission-before.json', obj)
        pilot.save(folder/'admission-proposed.json', proposed)
        if proposed != original:
            changed = True  # Retain cleanup responsibility after ambiguous API timeouts.
            pilot.kube(['patch', 'validatingadmissionpolicy', POLICY, '--type=json', '-p', json.dumps([
                {'op': 'test', 'path': '/spec', 'value': original},
                {'op': 'replace', 'path': '/spec', 'value': proposed}])])
        receipt['admission_checks'] = admission_checks(args.run_id)
        pilot.save(folder/'admission-checks.json', receipt['admission_checks'])
        result = pilot.run_protocol(args.run_id, folder/'capture', profile='balanced',
                                    target_service='shippingservice')
        if not result['passed']:
            raise ValueError('Capture failed; retain its actual receipt')
        receipt['phase_latency'] = phase_latency(folder/'capture', 'shippingservice')
        if not receipt['phase_latency']['effect_and_recovery_passed']:
            raise ValueError('Shipping effect/recovery gate failed')
        receipt['passed'] = True
    except BaseException as exc:
        receipt['error'] = str(exc)
    finally:
        if changed:
            try:
                current = pilot.kjson(['get', 'validatingadmissionpolicy', POLICY, '-o', 'json'])['spec']
                if current != original:
                    if current != proposed:
                        raise ValueError('Policy changed externally; refusing to overwrite')
                    pilot.kube(['patch', 'validatingadmissionpolicy', POLICY, '--type=json', '-p', json.dumps([
                        {'op': 'test', 'path': '/spec', 'value': proposed},
                        {'op': 'replace', 'path': '/spec', 'value': original}])])
                restored = pilot.kjson(['get', 'validatingadmissionpolicy', POLICY, '-o', 'json'])['spec']
                if restored != original:
                    raise ValueError('Admission restoration differs from original')
            except Exception as exc:
                receipt['policy_restoration_errors'].append(str(exc))
        receipt['passed'] &= not receipt['policy_restoration_errors']
        receipt['finished_at'] = pilot.utc()
        pilot.save(folder/'receipt.json', receipt)
        print(json.dumps(receipt), flush=True)
    return 0 if receipt['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
