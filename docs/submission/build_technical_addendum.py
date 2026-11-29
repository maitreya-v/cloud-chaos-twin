"""Build the dated technical supplement from verified measured receipts only."""
from pathlib import Path
from functools import partial
import json
from xml.sax.saxutils import escape

import reportlab
from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,Table,TableStyle,PageBreak

ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'docs/submission/Cloud-Chaos-Twin-Technical-Addendum.pdf'
URL='https://github.com/maitreya-v/cloud-chaos-twin'
TAG='technical-completion-2026-11-29'
INK=colors.HexColor('#103139');GREEN=colors.HexColor('#226957');PALE=colors.HexColor('#E5F0EC')


def build():
    def load(name):return json.loads((ROOT/'docs/evidence'/name).read_text())
    live=load('CCT-live-application-pipeline-20261129.json')
    loss=load('CCT-packet-loss-validation-20261129.json')
    packet=load('CCT-technical-completion-20261129.json')['private_evidence_packet']
    if not live['passed'] or not loss['passed'] or len(loss['runs'])!=2:raise ValueError('Verified measurements are required')
    for name,file in [('Vera','Vera.ttf'),('VeraB','VeraBd.ttf')]:
        pdfmetrics.registerFont(TTFont(name,str(Path(reportlab.__file__).parent/'fonts'/file)))
    pdfmetrics.registerFontFamily('Vera',normal='Vera',bold='VeraB',italic='Vera',boldItalic='VeraB')
    styles={name:ParagraphStyle(name,fontName='VeraB' if name in ('title','heading') else 'Vera',
        fontSize=size,leading=size*1.38,textColor=GREEN if name=='heading' else INK,spaceAfter=9)
        for name,size in [('title',21),('heading',12),('body',9.3),('small',8.1)]}
    story=[]
    def p(text,kind='body'):return Paragraph(text,styles[kind])
    def add(text,kind='body'):story.append(p(text,kind))
    def table(rows,widths):
        cells=[[p(('<b>'+escape(str(c))+'</b>') if i==0 else escape(str(c)),'small') for c in row] for i,row in enumerate(rows)]
        t=Table(cells,colWidths=widths,repeatRows=1,hAlign='LEFT')
        t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),PALE),('VALIGN',(0,0),(-1,-1),'TOP'),
            ('LINEBELOW',(0,0),(-1,0),.7,GREEN),('BOTTOMPADDING',(0,0),(-1,-1),6),('TOPPADDING',(0,0),(-1,-1),6)]))
        story.extend([t,Spacer(1,10)])
    add('Cloud Chaos Twin','title')
    add('Technical validation follow-up · November 29, 2026','heading')
    add('Supplement to the frozen November 28 submission. This records later processing and failure-mechanism measurements. It does not replace the original forecast trials or establish reliable prediction.')
    add('Live application processing and feature publication','heading')
    add(f"Run <b>{live['run_id']}</b> passed with {live['broker_messages']} Kafka messages, {sum(live['counts'].values()):,} normalized records and {live['commits_while_workload_active']} commits during active shopping. Every physical broker offset and normalized content hash reconciled. A clean checkpoint restart preserved committed files byte for byte.")
    rows=[['Signal','Rows','Event to saved p95','Broker to saved p95']]
    for name,label in [('spans','Traces'),('metrics','Metrics'),('logs','Selected logs')]:
        v=live['delay_ms'][name];rows.append([label,f"{live['counts'][name]:,}",f"{v['event_to_commit_p95']/1000:.3f} s",f"{v['broker_to_commit_p95']/1000:.3f} s"])
    table(rows,[128,80,150,148])
    rows=[['Observed feature','First publication p95','Latest revision p95']]
    for name,label in [('service_windows','Service windows'),('edge_windows','Dependency edges')]:
        v=live['features'][name];rows.append([label,f"{v['first_publication_p95_ms']/1000:.3f} s",f"{v['latest_observed_revision_p95_ms']/1000:.3f} s"])
    table(rows,[170,168,168])
    v=live['independent_verification']
    add(f"A separate read reconstructed {v['final_service_windows_recomputed']} final service windows and {v['final_edge_windows_recomputed']} edge windows. Feature delays are measured from window end. These are revisable observations, with <b>complete=false</b>; ingestion does not certify independent request coverage or health labels.")
    add('The shared Collector capture includes background telemetry. Selected frontend/checkout stdout events are redacted and relayed over OTLP. Spark reads Kafka and writes Parquet; bounded normalization and grouping run in its microbatch driver. This two-minute capture is not a maximum-throughput or multi-host benchmark. The Collector was restored exactly and the private broker stopped.','small')
    add('Two failed live attempts remain separate: a cleanup-handler variable collision and rejection of a valid empty ProtoJSON log array. Both were corrected before the successful run.','small')
    story.append(PageBreak())
    add('Second failure mechanism','title')
    add('Two held-out packet-loss trials','heading')
    add('Each trial configured 10% outgoing packet loss on one catalog pod for 30 seconds, after warm-up and a 120-second healthy baseline, followed by at least 120 seconds of observed recovery. The fixed p95 effect gate, full independent coverage and exact restoration were required. The ten-service health rules, training thresholds, 0.8 candidate, 30-second horizon and observed-pending-v2 scoring policy stayed unchanged.')
    rows=[['Run suffix','Healthy caller p95','Loss caller p95','Recovered p95']]
    for run,value in loss['runs'].items():
        e=value['effect'];rows.append([run.rsplit('-',1)[-1],*[f"{e[k]['p95_ms']:.3f} ms" for k in ('healthy','loss_active','recovery')]])
    table(rows,[80,142,142,142])
    runs=list(loss['runs']);rows=[['Method','Test 01: TP/FP/FN; F1','Test 02: TP/FP/FN; F1']]
    method_names={'near_limit':'Near-limit','no_additional':'No additional','reverse_one_hop':'Reverse one-hop','reverse_reachable':'Reverse reachable','distance_weighted':'Distance weighted','temporal_risk':'Temporal risk'}
    for method,label in method_names.items():
        row=[label]
        for run in runs:
            score=next(m for m in loss['runs'][run]['scores']['methods'] if m['method']==method)
            f1='undefined' if score['micro_f1'] is None else f"{score['micro_f1']:.4f}"
            row.append(f"{score['tp']}/{score['fp']}/{score['fn']}; {f1}")
        rows.append(row)
    table(rows,[146,180,180])
    for run,value in loss['runs'].items():
        for warning in value['matched_near_limit_warnings']:
            timing=f"Test {run.rsplit('-',1)[-1]}: {warning['service']} warning lead {warning['signed_warning_ms']/1000:.3f} s. "
            if warning['warning_preceded_fault_request']:
                timing+=f"It preceded the fault request by {warning['fault_request_minus_emission_ms']/1000:.3f} s; this does not establish causal prediction."
            add(timing,'small')
    add('All six evaluations were reproduced from saved prospective predictions and independently rebuilt outcome windows. Counts are service/cutoff pairs; overlapping horizons are correlated. Full per-method coverage and signed warning leads are in the linked receipt. The earlier excluded campaign failed a strict two-millisecond timing guard during a supported wall-clock discontinuity; it contributes no forecast scores. No guard was relaxed.','small')
    add('Interpretation and reproduction','heading')
    add('These measurements close the two previously unmeasured engineering experiments. Reliable warning performance remains unproven. Forecasts used the independent direct-query path; these data do not establish warning lead time through Kafka and Spark. The November 28 test reported 1 TP / 3 FP / 14 FN and micro F1 0.1053. Its warning preceded the fault request, so its timing does not prove that fault caused the signal.','small')
    add(f'<link href="{URL}/tree/{TAG}/docs/TECHNICAL_COMPLETION.md" color="#226957"><u>Results, exact run IDs, commands and artifact hashes</u></link> · <link href="{URL}" color="#226957"><u>Project repository</u></link>','small')
    add('Private packet: '+escape(packet['filename'])+'<br/>SHA-256: <font name="Courier" size="7">'+packet['sha256']+'</font>','small')
    def footer(c,doc):
        c.setStrokeColor(GREEN);c.line(53,43,559,43);c.setFont('Vera',8);c.setFillColor(INK)
        c.drawString(53,30,'Group 1 · Technical validation supplement · November 29, 2026')
        c.drawRightString(559,30,str(doc.page))
    doc=SimpleDocTemplate(str(OUT),pagesize=letter,rightMargin=53,leftMargin=53,topMargin=45,bottomMargin=54,
        title='Cloud Chaos Twin | Technical validation follow-up',author='Stony Brook University, Group 1',invariant=True)
    doc.build(story,onFirstPage=footer,onLaterPages=footer,canvasmaker=partial(canvas.Canvas,invariant=True))
    return OUT


if __name__=='__main__':print(build())
