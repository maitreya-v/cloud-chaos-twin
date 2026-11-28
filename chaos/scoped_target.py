"""Temporary owner-only shipping delay; original admission policy is restored."""
import copy
import json
import time

from observability.paired import get,kube,save


def shipping_spec(original):
    spec=copy.deepcopy(original)
    checks=spec['validations']
    entry=next(r for r in checks if r.get('message','').startswith('Use the approved productcatalog'))
    clause=("object.metadata.name == 'cct-shipping-delay' && has(object.spec.selector.labelSelectors) && "
        "object.spec.selector.labelSelectors.size() == 1 && 'app' in object.spec.selector.labelSelectors && "
        "object.spec.selector.labelSelectors.app == 'shippingservice' && object.spec.duration == '30s' && "
        "object.spec.delay.latency == '100ms' && object.spec.delay.jitter == '10ms' && "
        "((request.userInfo.username == 'kubernetes-admin' && 'kubeadm:cluster-admins' in request.userInfo.groups) || "
        "(request.operation == 'UPDATE' && oldObject != null && oldObject.spec == object.spec))")
    entry['expression']='('+entry['expression']+') || ('+clause+')'
    entry['message']='Use the approved pilot/canary or the fixed owner-only shipping trial.'
    return spec


class ShippingScope:
    def __init__(self,directory,run):
        self.directory=directory;self.run=run;self.original=None;self.expected=None

    def install(self):
        if get(['get','networkchaos','-A','-o','json'])['items']:raise ValueError('Existing fault prevents temporary target scope')
        identity=get(['auth','whoami','-o','json'])['status']['userInfo']
        if identity['username']!='kubernetes-admin' or 'kubeadm:cluster-admins' not in identity['groups']:
            raise ValueError('The shipping extension is restricted to the verified owner identity')
        self.original=get(['get','validatingadmissionpolicy','cct-networkchaos-scope','-o','json'])
        self.expected=shipping_spec(self.original['spec'])
        save(self.directory/'fault-scope.before.json',self.original)
        save(self.directory/'fault-scope.expected.json',self.expected)
        patch=[{'op':'test','path':'/metadata/uid','value':self.original['metadata']['uid']},
               {'op':'test','path':'/spec','value':self.original['spec']},
               {'op':'replace','path':'/spec','value':self.expected}]
        kube(['patch','validatingadmissionpolicy','cct-networkchaos-scope','--type=json','-p',json.dumps(patch)])
        for _ in range(25):
            current=get(['get','validatingadmissionpolicy','cct-networkchaos-scope','-o','json'])
            status=current.get('status',{})
            if status.get('observedGeneration',0)>=current['metadata']['generation']:
                if status.get('typeChecking',{}).get('expressionWarnings'):raise ValueError('Shipping scope has expression warnings')
                break
            time.sleep(.2)
        else:raise ValueError('Shipping scope did not finish compilation')
        from scripts.cct10_pilot import fault_manifest
        for _ in range(40):
            try:kube(['create','--dry-run=server','-f','-'],fault_manifest(self.run,'shippingservice'));break
            except RuntimeError:time.sleep(.25)
        else:raise ValueError('Shipping scope did not become active in admission')

    def restore(self):
        if self.original is None:return []
        errors=[]
        try:
            fault=get(['-n','cct-app','get','networkchaos','cct-shipping-delay','--ignore-not-found','-o','json'])
            if fault:
                if fault['metadata'].get('annotations',{}).get('cct.run_id')!=self.run:
                    raise ValueError('Shipping fault ownership changed')
                kube(['-n','cct-app','delete','networkchaos','cct-shipping-delay','--wait=false'])
                for _ in range(45):
                    if not get(['-n','cct-app','get','networkchaos','cct-shipping-delay','--ignore-not-found','-o','json']):break
                    time.sleep(1)
                else:raise ValueError('Shipping recovery finalizer has not completed')
            current=get(['get','validatingadmissionpolicy','cct-networkchaos-scope','-o','json'])
            if current['spec']!=self.original['spec']:
                if current['spec']!=self.expected:raise ValueError('Admission scope changed outside this session')
                patch=[{'op':'test','path':'/spec','value':self.expected},
                       {'op':'replace','path':'/spec','value':self.original['spec']}]
                kube(['patch','validatingadmissionpolicy','cct-networkchaos-scope','--type=json','-p',json.dumps(patch)])
            if get(['get','validatingadmissionpolicy','cct-networkchaos-scope','-o','json'])['spec']!=self.original['spec']:
                raise ValueError('Original admission policy did not restore')
            from scripts.cct10_pilot import fault_manifest
            for _ in range(40):
                try:kube(['create','--dry-run=server','-f','-'],fault_manifest(self.run,'shippingservice'))
                except RuntimeError as error:
                    if 'Use the approved productcatalog pilot name/selector' in str(error):break
                    raise
                time.sleep(.25)
            else:raise ValueError('Original admission denial did not become active')
        except Exception as e:errors.append(str(e))
        save(self.directory/'fault-scope.restored.json',{'restored':not errors,'errors':errors})
        return errors
