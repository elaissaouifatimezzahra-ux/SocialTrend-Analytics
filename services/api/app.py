"""Read-only REST API for stored, real aggregate snapshots."""
from contextlib import asynccontextmanager
import csv
from datetime import datetime,timezone
from enum import Enum
import io
import json
from typing import Annotated
from fastapi import Depends,FastAPI,HTTPException,Query,Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse,Response
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel,Field,model_validator
from pymongo.errors import PyMongoError
from .repository import database,runs,metrics,rows,MINIMUM_GROUP


@asynccontextmanager
async def lifespan(app):
    import anyio.to_thread
    anyio.to_thread.current_default_thread_limiter().total_tokens=4
    yield


app=FastAPI(title='SocialTrend Analytics',version='1.0.0',description='Agrégats réels en snapshots locaux. Aucun texte ni identifiant de publication.',lifespan=lifespan)
app.add_middleware(CORSMiddleware,allow_origins=['http://localhost:15173','http://127.0.0.1:15173'],allow_methods=['GET'],allow_headers=['Content-Type'],allow_credentials=False)
app.add_middleware(TrustedHostMiddleware,allowed_hosts=['127.0.0.1','localhost','testserver'])


@app.middleware('http')
async def headers(request,call_next):
    response=await call_next(request)
    response.headers.update({'X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer','Cache-Control':'no-store'})
    return response


@app.exception_handler(PyMongoError)
async def mongo_error(request,exc):return JSONResponse(status_code=503,content={'detail':'MongoDB indisponible. Vérifiez le démarrage local ; aucun résultat de remplacement.'})


@app.exception_handler(OSError)
async def configuration_error(request,exc):return JSONResponse(status_code=503,content={'detail':'Configuration locale indisponible. Vérifiez les prérequis et les secrets privés.'})


@app.exception_handler(RequestValidationError)
async def validation_error(request,exc):
    return JSONResponse(status_code=422,content={'detail':[{'loc':list(e['loc']),'type':e['type'],'msg':e['msg']} for e in exc.errors()]})


class Filters(BaseModel):
    run_id:str|None=Field(default=None,pattern=r'^[A-Za-z0-9-]{1,40}$')
    page:int=Field(default=1,ge=1,le=10000)
    limit:int=Field(default=20,ge=1,le=100)
    since:datetime|None=None
    until:datetime|None=None

    @model_validator(mode='after')
    def dates(self):
        for v in (self.since,self.until):
            if v is not None and v.utcoffset() is None:raise ValueError('Les dates doivent préciser le fuseau UTC ou un décalage.')
        if self.since and self.until and self.since>self.until:raise ValueError('since doit précéder until')
        return self


F=Annotated[Filters,Query()]


class Page(BaseModel):
    run_id:str
    kind:str
    page:int
    limit:int
    total:int
    items:list[dict]
    meta:dict


def selected(db,f):
    available=runs(db)
    run=f.run_id or (available[0]['run_id'] if available else None)
    if not run or run not in {r['run_id'] for r in available}:raise HTTPException(404,'Run publié absent ou expiré')
    return run


def data_for(db,kind,run,f):
    if kind in ('overview','pipeline','reports'):
        return [metrics(db,run)]
    if kind=='languages':return metrics(db,run)['top_languages']
    collection={'hashtags':'hashtag_stats','sentiments':'sentiment_stats','topics':'topic_stats','timeline':'hourly_metrics','daily':'daily_metrics'}.get(kind,kind)
    data=rows(db,collection,run)
    if f.since or f.until:
        if kind not in ('timeline','daily'):raise HTTPException(422,'Le filtre temporel est disponible pour les séries horaires et journalières uniquement.')
        def within(row):
            t=datetime.fromisoformat(row['period'].replace('Z','+00:00'))
            return (not f.since or t>=f.since) and (not f.until or t<=f.until)
        data=[r for r in data if within(r)]
    if kind in ('timeline','daily'):data.sort(key=lambda r:r['period'])
    elif kind=='topics':data.sort(key=lambda r:r['topic_id'])
    else:data.sort(key=lambda r:(-r.get('count',0),str(r.get('hashtag',r.get('sentiment','')))))
    return data


@app.get('/health')
def health(db=Depends(database)):
    db.command('ping')
    # A real reader query checks authentication, not just TCP reachability.
    db.pipeline_metrics.find_one({}, {'_id':0,'run_id':1})
    return {'status':'ok','database':'authenticated_reader','mode':'stored_snapshots'}


@app.get('/api/runs')
def available_runs(db=Depends(database)):return {'items':runs(db),'limit':100,'mode':'stored_snapshots'}


class Kind(str,Enum):
    overview='overview';hashtags='hashtags';trends='trends';timeline='timeline';daily='daily';languages='languages'
    sentiments='sentiments';topics='topics';alerts='alerts';pipeline='pipeline';reports='reports'


def read_page(kind:Kind,f:Filters,db):
    run=selected(db,f)
    if (f.since or f.until) and kind.value not in ('timeline','daily'):raise HTTPException(422,'Ce snapshot ne permet pas de recalculer cet agrégat sur une autre période.')
    data=data_for(db,kind.value,run,f);start=(f.page-1)*f.limit
    meta=dict(mode='stored_snapshots',minimum_group=MINIMUM_GROUP,small_groups_suppressed=True,
              as_of=metrics(db,run).get('created_at'),history_status=metrics(db,run).get('activity',{}).get('status','unknown'),
              time_scope='filtered_buckets' if kind.value in ('timeline','daily') else 'complete_run',
              note='Instantané borné ; aucune simultanéité continue revendiquée. Les groupes de moins de cinq sont masqués.')
    return Page(run_id=run,kind=kind.value,page=f.page,limit=f.limit,total=len(data),items=data[start:start+f.limit],meta=meta)


@app.get('/api/data/{kind}',response_model=Page)
def aggregate(kind:Kind,f:F,db=Depends(database)):return read_page(kind,f,db)


# Named routes make the REST contract straightforward for scripts and Swagger.
def register(kind):
    def endpoint(f:F,db=Depends(database)):return read_page(kind,f,db)
    app.add_api_route('/api/'+kind.value,endpoint,methods=['GET'],response_model=Page,name='get_'+kind.value)
for kind in Kind:register(kind)


def csv_cell(value):
    text=json.dumps(value,ensure_ascii=False) if isinstance(value,(list,dict)) else '' if value is None else str(value)
    return "'"+text if text.lstrip().startswith(('=','+','-','@','\t','\r')) else text


@app.get('/api/export/{kind}.csv')
def export(kind:Kind,f:F,db=Depends(database)):
    run=selected(db,f)
    if (f.since or f.until) and kind.value not in ('timeline','daily'):raise HTTPException(422,'Filtre temporel non disponible sur cet agrégat')
    data=data_for(db,kind.value,run,f)
    if len(data)>1000:raise HTTPException(413,'Export limité à 1 000 agrégats')
    fields=sorted({k for row in data for k in row});out=io.StringIO(newline='')
    writer=csv.writer(out);writer.writerow(['run_id',*fields])
    for row in data:writer.writerow([run,*[csv_cell(row.get(k)) for k in fields]])
    return Response('\ufeff'+out.getvalue(),media_type='text/csv; charset=utf-8',headers={'Content-Disposition':f'attachment; filename="socialtrend-{kind.value}-{run}.csv"'})
