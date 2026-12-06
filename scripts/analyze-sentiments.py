"""Offline resumable CPU inference; never sends a publication to an external service."""
import os
os.environ.update(HF_HUB_OFFLINE='1',TRANSFORMERS_OFFLINE='1',HF_HUB_DISABLE_TELEMETRY='1',OMP_NUM_THREADS='2',MKL_NUM_THREADS='2')
import argparse,ctypes,hashlib,json,sys,time,threading
from datetime import datetime,timezone
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'services'),str(ROOT/'scripts'),str(ROOT/'infrastructure/integration')]
from socialtrend.sentiment import analyze_sentiment
from socialtrend.collector import atomic_json as original_atomic_json
from phase67_resources import disk_guard
from monitor_memory import host_available_mib

REV='f2f1202b1bdeb07342385c3f807f9c07cd8f5cf8'
WEIGHTS='93316a86051c359748c5d5453e7660c69a21a57cfb477892f95f539e3e171196'
CAP_MIB=3584


def atomic_json(path,value):
    for attempt in range(12):
        try:
            original_atomic_json(path,value)
            return
        except PermissionError:
            if attempt==11:raise
            time.sleep(min(.1*2**attempt,2))


def resume_state(path,revision,input_hash):
    state=json.loads(path.read_text()) if path.exists() else dict(revision=revision,input_sha256=input_hash,results={})
    if state['revision']!=revision or state['input_sha256']!=input_hash:raise RuntimeError('Resume metadata mismatch')
    temporary=path.with_suffix('.tmp')
    if temporary.exists():
        pending=json.loads(temporary.read_text())
        if (pending['revision']!=revision or pending['input_sha256']!=input_hash
            or not all(pending['results'].get(k)==v for k,v in state['results'].items())):
            raise RuntimeError('Conflicting pending state requires inspection')
        state=pending;atomic_json(path,state)
    return state


def process_memory():
    class Counters(ctypes.Structure):
        _fields_=[('cb',ctypes.c_ulong),('faults',ctypes.c_ulong)]+[(k,ctypes.c_size_t) for k in (
            'peak_working','working','peak_paged','paged','peak_nonpaged','nonpaged','pagefile','peak_pagefile','private')]
    c=Counters();c.cb=ctypes.sizeof(c)
    if not ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(-1),ctypes.byref(c),c.cb):raise RuntimeError('Process telemetry unavailable')
    return dict(working_mib=c.working/1024**2,peak_working_mib=c.peak_working/1024**2,
                private_mib=c.private/1024**2,peak_private_mib=c.peak_pagefile/1024**2)


def main():
    p=argparse.ArgumentParser();p.add_argument('--run-id',default='bluesky-20261205-b');p.add_argument('--docker-paused',action='store_true');a=p.parse_args()
    import re,subprocess
    if not re.fullmatch('[A-Za-z0-9-]{1,40}',a.run_id):raise ValueError('Invalid run ID')
    directory=ROOT/'data/business'/a.run_id
    complete=directory/'nlp-inference.json'
    if complete.exists():
        disk_guard()
        proof=json.loads(complete.read_text());manifest=json.loads((directory/'nlp-input-manifest.json').read_text())
        source=directory/'nlp-input.jsonl';state=json.loads((directory/'inference-state.json').read_text())
        if (proof.get('status')!='PASS' or state['revision']!=REV or proof['revision']!=REV
            or state['input_sha256']!=manifest['sha256'] or hashlib.sha256(source.read_bytes()).hexdigest()!=manifest['sha256']
            or len(state['results'])!=manifest['rows'] or proof['rows']!=manifest['rows']):
            raise RuntimeError('Existing completed inference integrity mismatch')
        from collections import Counter
        if dict(Counter(v['nlp_status'] for v in state['results'].values()))!=proof['statuses']:raise RuntimeError('Existing result statuses differ')
        if dict(Counter(v['sentiment'] for v in state['results'].values() if v['sentiment'] is not None))!=proof['sentiments']:raise RuntimeError('Existing sentiment counts differ')
        print(json.dumps(dict(proof,reused=True)),flush=True)
        return
    if a.docker_paused:
        if not (ROOT/'infrastructure/runtime/nlp/docker-pause.json').exists():raise RuntimeError('Missing authorized pause record')
        if subprocess.run(['docker','info'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=15).returncode==0:raise RuntimeError('Docker pause flag requires stopped engine')
    elif subprocess.check_output(['docker','ps','-q','--filter','label=com.docker.compose.project=socialtrend-a'],text=True).strip():raise RuntimeError('NLP requires all SocialTrend containers stopped')
    disk_guard()
    samples=[]
    stable=0;admission_deadline=time.monotonic()+180
    while time.monotonic()<admission_deadline:
        available=host_available_mib();samples.append(available)
        print(json.dumps(dict(nlp_admission_windows_mib=available,required_mib=CAP_MIB+1024)),flush=True)
        stable=stable+1 if available>=CAP_MIB+1024 else 0
        if stable==3:break
        time.sleep(5)
    if stable!=3:raise RuntimeError('Offline NLP cold admission requires stable 4.5 GiB Windows available')
    directory=ROOT/'data/business'/a.run_id
    source=directory/'nlp-input.jsonl';content=source.read_bytes();manifest=json.loads((directory/'nlp-input-manifest.json').read_text())
    if len(content)>8*1024**2 or hashlib.sha256(content).hexdigest()!=manifest['sha256']:raise RuntimeError('NLP transfer integrity mismatch')
    rows=[json.loads(s) for s in content.decode('utf-8').splitlines()]
    if not 1<=len(rows)<=1000 or len(rows)!=manifest['rows'] or len({r['post_id'] for r in rows})!=len(rows):raise RuntimeError('NLP input count mismatch')
    snapshot=Path(os.environ['LOCALAPPDATA'])/'SocialTrend-Analytics/nlp/huggingface/hub/models--cardiffnlp--twitter-xlm-roberta-base-sentiment/snapshots'/REV
    h=hashlib.sha256()
    with (snapshot/'pytorch_model.bin').open('rb') as f:
        for block in iter(lambda:f.read(8*1024**2),b''):h.update(block)
    if h.hexdigest()!=WEIGHTS:raise RuntimeError('Unqualified model weights')
    path=directory/'inference-state.json'
    state=resume_state(path,REV,manifest['sha256'])
    stopped=threading.Event();finished=threading.Event();telemetry=[];reason=[]
    def monitor():
        while not finished.is_set():
            try:
                memory=process_memory();free=host_available_mib();telemetry.append(dict(free_windows_mib=free,**memory))
                if free<=1152 or max(memory['peak_working_mib'],memory['peak_private_mib'])>=.85*CAP_MIB:
                    reason.append('NLP memory qualification/reserve reached');stopped.set()
                disk_guard()
            except Exception as e:reason.append(type(e).__name__);stopped.set()
            finished.wait(1)
    thread=threading.Thread(target=monitor,daemon=True);thread.start()
    cpu_start=time.process_time();start=time.monotonic()
    try:
        import torch
        from transformers import AutoTokenizer,AutoModelForSequenceClassification,pipeline
        torch.set_num_threads(2);torch.set_num_interop_threads(1)
        tokenizer=AutoTokenizer.from_pretrained(snapshot,local_files_only=True,trust_remote_code=False,use_fast=False)
        model=AutoModelForSequenceClassification.from_pretrained(snapshot,local_files_only=True,trust_remote_code=False,weights_only=True)
        if {int(k):str(v).lower() for k,v in model.config.id2label.items()}!={0:'negative',1:'neutral',2:'positive'}:raise RuntimeError('Model label mapping mismatch')
        model.eval();classifier=pipeline('text-classification',model=model,tokenizer=tokenizer,device=-1)
        trained={'ar','en','fr','de','hi','it','es','pt'}
        pending=[r for r in rows if r['post_id'] not in state['results']]
        for offset in range(0,len(pending),4):
            if stopped.is_set():raise RuntimeError(reason[-1])
            batch=pending[offset:offset+4];nonempty=[r for r in batch if r['text'].strip()]
            predictions=[]
            try:
                with torch.inference_mode():
                    if nonempty:predictions=classifier([r['text'] for r in nonempty],batch_size=4,truncation=True,max_length=128)
            except RuntimeError as e:
                if 'memory' in str(e).lower():raise RuntimeError('Model memory error; stop before further inference') from None
                predictions=[None]*len(nonempty)
            predicted=dict(zip([r['post_id'] for r in nonempty],predictions))
            for row in batch:
                pred=predicted.get(row['post_id'])
                try:
                    if row['text'].strip() and pred is None:raise ValueError('Inference failed')
                    result=analyze_sentiment(row['text'],lambda *_args,**_kw:[pred],REV)
                except (ValueError,KeyError,TypeError):
                    result=dict(nlp_status='failed_inference',sentiment=None,sentiment_score=None,
                                model='cardiffnlp/twitter-xlm-roberta-base-sentiment',model_version=REV,
                                inferred_at=datetime.now(timezone.utc).isoformat())
                language=row['language'].split('-')[0]
                result['language_status']='unknown_declared' if language=='und' else 'finetune_language' if language in trained else 'outside_finetune_languages'
                state['results'][row['post_id']]=result
            atomic_json(path,state)
            print(json.dumps(dict(completed=len(state['results']),total=len(rows))),flush=True)
        if stopped.is_set():raise RuntimeError(reason[-1])
    finally:
        finished.set();thread.join(5)
        atomic_json(directory/'nlp-memory.json',dict(cap_mib=CAP_MIB,admission_samples=samples,samples=telemetry,
            reason=reason,cpu_seconds=time.process_time()-cpu_start,duration_seconds=time.monotonic()-start))
    from collections import Counter
    summary=dict(status='PASS',run_id=a.run_id,rows=len(state['results']),
                 statuses=dict(Counter(v['nlp_status'] for v in state['results'].values())),
                 sentiments=dict(Counter(v['sentiment'] for v in state['results'].values() if v['sentiment'] is not None)),revision=REV)
    atomic_json(directory/'nlp-inference.json',summary);print(json.dumps(summary),flush=True)


if __name__=='__main__':main()
