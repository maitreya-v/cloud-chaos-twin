"""Low-rate, two-minute real shopping source for the live pipeline check."""
import json
import os
from pathlib import Path
import secrets
import time
import requests


def main():
    start=time.time();session=requests.Session();count=failures=journeys=0
    print(json.dumps({'phase':'live','started_epoch':start}),flush=True)
    while time.time()-start<120 and not Path('/results/stop').exists():
        for method,path,body,expected in [
            ('GET','/',None,200),('POST','/cart',{'product_id':'0PUK6V6EV0','quantity':'1'},302),
            ('POST','/cart/checkout',{'email':'cct-live@example.invalid','street_address':'1 Test Street','zip_code':'11794','city':'Test City','state':'NY','country':'United States','credit_card_number':'4111111111111111','credit_card_expiration_month':'12','credit_card_expiration_year':'2030','credit_card_cvv':'123'},200)]:
            trace=secrets.token_hex(16);parent=secrets.token_hex(8)
            r=session.request(method,'http://frontend'+path,data=body,headers={'traceparent':f'00-{trace}-{parent}-01'},allow_redirects=False,timeout=8)
            okay=r.status_code==expected and (path!='/cart/checkout' or 'Your order is complete!' in r.text)
            count+=1;failures+=not okay
            if not okay:raise RuntimeError('Live shopping request failed')
        journeys+=1
        Path('/results/progress.json').write_text(json.dumps({'requests':count,'failures':failures,'journeys':journeys,'started_epoch':start})+'\n')
        time.sleep(1)
    report={'requests':count,'failures':failures,'journeys':journeys,'started_epoch':start,'ended_epoch':time.time()}
    Path('/results/report.json').write_text(json.dumps(report)+'\n');print(json.dumps(report),flush=True)


if __name__=='__main__':main()
