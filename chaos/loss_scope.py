"""Fixed owner-only 10% catalog packet loss, with exact policy restoration."""
import copy
import json
import time

from observability.paired import get, kube, save
from scripts.cct10_pilot import fault_manifest, owned_delete

POLICY = 'cct-networkchaos-scope'


def scoped_spec(original):
    result=copy.deepcopy(original)
    if len(result['validations'])!=15 or result.get('failurePolicy')!='Fail':
        raise ValueError('Unexpected admission policy; refusing a positional extension')
    if 'action' not in result['validations'][1]['expression'] or 'delay.latency' not in result['validations'][6]['expression']:
        raise ValueError('Delay validation layout changed')
    fixed=("object.metadata.name == 'cct-productcatalog-loss' && object.spec.action == 'loss' && "
           "object.spec.mode == 'one' && object.spec.duration == '30s' && object.spec.direction == 'to' && "
           "has(object.spec.loss) && object.spec.loss.loss == '10' && object.spec.loss.correlation == '0' && "
           "has(object.spec.selector.labelSelectors) && object.spec.selector.labelSelectors.size() == 1 && "
           "'app' in object.spec.selector.labelSelectors && object.spec.selector.labelSelectors.app == 'productcatalogservice' && "
           "((request.userInfo.username == 'kubernetes-admin' && 'kubeadm:cluster-admins' in request.userInfo.groups) || "
           "(request.operation == 'UPDATE' && oldObject != null && oldObject.spec == object.spec))")
    # Namespace, duration bounds, target/device and annotation restrictions stay
    # active. Only the six delay-specific checks receive the fixed exception.
    for index in (1,3,6,7,8,9):
        entry=result['validations'][index]
        entry['expression']='('+fixed+') || ('+entry['expression']+')'
    return result


class LossScope:
    def __init__(self,directory):
        self.directory=directory;self.original=None;self.expected=None;self.runs=[]

    def install(self,run):
        if get(['get','networkchaos','-A','-o','json'])['items']:raise ValueError('Another fault is active')
        who=get(['auth','whoami','-o','json'])['status']['userInfo']
        if who['username']!='kubernetes-admin' or 'kubeadm:cluster-admins' not in who['groups']:
            raise ValueError('Packet loss requires the verified local owner identity')
        self.original=get(['get','validatingadmissionpolicy',POLICY,'-o','json'])
        self.expected=scoped_spec(self.original['spec'])
        save(self.directory/'admission.before.json',self.original)
        save(self.directory/'admission.temporary.json',self.expected)
        kube(['patch','validatingadmissionpolicy',POLICY,'--type=json','-p',json.dumps([
            {'op':'test','path':'/metadata/uid','value':self.original['metadata']['uid']},
            {'op':'test','path':'/spec','value':self.original['spec']},
            {'op':'replace','path':'/spec','value':self.expected}])])
        for _ in range(40):
            current=get(['get','validatingadmissionpolicy',POLICY,'-o','json'])
            status=current.get('status',{})
            if status.get('observedGeneration',0)>=current['metadata']['generation']:
                warnings=status.get('typeChecking',{}).get('expressionWarnings',[])
                if warnings:raise ValueError('Packet-loss admission has expression warnings: '+str(warnings))
                try:kube(['create','--dry-run=server','-f','-'],fault_manifest(run,mechanism='loss'));return
                except RuntimeError:pass
            time.sleep(.25)
        raise ValueError('Fixed packet-loss admission did not become active')

    def restore(self):
        errors=[]
        if self.original is None:return errors
        try:
            fault=get(['-n','cct-app','get','networkchaos','cct-productcatalog-loss','--ignore-not-found','-o','json'])
            if fault:
                run=fault['metadata'].get('annotations',{}).get('cct.run_id')
                if run not in self.runs:raise ValueError('A different session owns the packet-loss fault')
                owned_delete('networkchaos','cct-productcatalog-loss',run)
            for _ in range(45):
                if not get(['-n','cct-app','get','networkchaos','cct-productcatalog-loss','--ignore-not-found','-o','json']):break
                time.sleep(1)
            else:raise ValueError('Packet-loss recovery finalizer is still active')
            current=get(['get','validatingadmissionpolicy',POLICY,'-o','json'])
            if current['metadata']['uid']!=self.original['metadata']['uid']:raise ValueError('Admission identity changed externally')
            if current['spec']!=self.original['spec']:
                if current['spec']!=self.expected:raise ValueError('Admission changed outside this experiment')
                kube(['patch','validatingadmissionpolicy',POLICY,'--type=json','-p',json.dumps([
                    {'op':'test','path':'/spec','value':self.expected},
                    {'op':'replace','path':'/spec','value':self.original['spec']}])])
            assert get(['get','validatingadmissionpolicy',POLICY,'-o','json'])['spec']==self.original['spec']
            for _ in range(40):
                try:kube(['create','--dry-run=server','-f','-'],fault_manifest(self.runs[0],mechanism='loss'))
                except RuntimeError as error:
                    if POLICY in str(error) and 'denied' in str(error).lower():break
                    raise
                time.sleep(.25)
            else:raise ValueError('Restored admission denial has not become effective')
        except Exception as error:errors.append(str(error))
        save(self.directory/'admission.restored.json',{'restored':not errors,'errors':errors})
        return errors
