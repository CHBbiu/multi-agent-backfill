"""Tailnet-only distribution of vetted notes. Matching happens in repair_node."""
import json
import logging
import re
import sqlite3
import threading
import time
import zipfile
import io
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import repair_memory as rm
from repair_history import _UNSAFE

PEERS = {'100.94.168.26':'rpa_C','100.96.17.33':'rpa_D','100.86.236.118':'rpa_G',
         '100.76.41.20':'rpa_G','100.100.167.53':'rpa_H','100.126.105.41':'rpa_I',
         '100.103.175.46':'rpa_J','100.79.200.119':'rpa_K'}
LOCK = threading.Lock()
CATALOG_LOCK = threading.Lock()
_cached = None
_expires = 0
FIELDS = 'case_id table source cause reason time level status success tags steps applicability verification published'.split()
FILES = ['repair_match.py','repair_node.py','repair_install.py',
         'round_guard.py','round_clock.py','rollout_node.py']
PORT=18944

def package():
    data=io.BytesIO()
    with zipfile.ZipFile(data,'w',compression=zipfile.ZIP_DEFLATED) as z:
        for name in FILES:
            z.writestr(zipfile.ZipInfo(name), (rm.HERE/name).read_bytes(),compress_type=zipfile.ZIP_DEFLATED)
    return data.getvalue()

def snapshot():
    global _cached, _expires
    # Verify once per burst, including requests from concurrent hourly tasks.
    with CATALOG_LOCK:
        if time.monotonic() >= _expires or _cached is None:
            _cached = verified_catalog()
            _expires = time.monotonic() + 300
        return _cached

def refresh():
    global _cached, _expires
    while True:
        time.sleep(120)
        try:
            fresh=verified_catalog()
            with CATALOG_LOCK:
                _cached=fresh
                _expires=time.monotonic()+300
        except Exception:
            logging.exception('Catalog refresh failed')

def verified_catalog():
    items=[]
    for c in rm.read_catalog():
        cid=c.get('case_id','')
        if not (c.get('published') and c.get('status') in {'待验证','已验证','优质经验'}
                and re.fullmatch('[a-f0-9]{32}',cid) and c.get('folder') in ('cases','repairs')):
            continue
        path=rm.PROJECT/c['folder']/(cid+'.md')
        if not path.is_file() or path.is_symlink() or path.resolve().parent!=(rm.PROJECT/c['folder']).resolve():
            continue
        if rm.digest(path.read_text(encoding='utf-8-sig'))!=c.get('file_hash'):
            continue
        item={k:c[k] for k in FIELDS}
        if _UNSAFE.search(json.dumps(item,ensure_ascii=False)):
            continue
        items.append(item)
    lessons=rm.HOME/'lessons.json'
    data={'version':1,'cases':items,'lessons':json.loads(lessons.read_text('utf8')) if lessons.exists() else []}
    data['digest']=rm.digest(data)
    return data

def scope(source,ref,table):
    if not re.fullmatch(r'[a-z0-9_]{1,110}',table):
        raise ValueError('table')
    if re.fullmatch('manual-'+source+'-[a-zA-Z0-9_.-]{1,90}',ref):
        return 'manual'
    if not re.fullmatch('[0-9a-f]{32}',ref):
        raise ValueError('ref')
    with closing(sqlite3.connect(rm.STATE.as_uri()+'?mode=ro',uri=True,timeout=1)) as db:
        for t in ('dispatch','history'):
            row=db.execute(f"SELECT g.source,g.tbl,d.phase FROM {t} d JOIN gap g ON g.id=d.gap_id WHERE d.id=?",(ref,)).fetchone()
            if row and row[0]==source and row[1].split('.')[-1].lower()==table and row[2] in rm.PHASES:
                return 'auto'
        # Late offline lookups may arrive after release. The immutable flight
        # proves scope only. An expired reservation is never a repair verdict.
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='expired_receipt_archive'").fetchone():
            row=db.execute("""SELECT a.gap_id,a.record,g.source,g.tbl FROM expired_receipt_archive a
                              JOIN gap g ON g.id=a.gap_id WHERE a.ref=?""",(ref,)).fetchone()
            if row and row[2]==source and row[3].split('.')[-1].lower()==table:
                flight=json.loads(row[1]).get('flight') or {}
                req=json.loads(flight.get('receipt') or '{}').get('req') or {}
                if (flight.get('id')==req.get('ref')==ref and flight.get('gap_id')==row[0]
                        and flight.get('phase')==req.get('phase') and req.get('phase') in rm.PHASES
                        and req.get('source')==source and not req.get('pilot')
                        and (req.get('scope') or {}).get('table','').split('.')[-1].lower()==table):
                    return 'auto'
    raise ValueError('scope')

def ingest(source,packet):
    ref,table=packet['ref'],packet['table']
    kind=scope(source,ref,table)
    prior=rm.read_event('lookup',ref)
    if prior and (prior['source'],prior['table'])!=(source,table):
        raise ValueError('scope mismatch')
    if packet['kind']=='lookup':
        reason=rm.clean(packet['reason'],180)
        if not reason or _UNSAFE.search(reason):raise ValueError('reason')
        q=rm.info(dict(source=source,table=table,reason=reason))
        ids=packet['ids']
        if not isinstance(ids,list) or len(ids)>2:raise ValueError('size')
        # Only previously distributed, still approved IDs may be counted.
        valid={c['case_id']:c for c in snapshot()['cases']}
        hits={c['case_id']:c for c in (prior or {}).get('cases',[])}
        for cid in ids:
            if cid in valid:
                hits[cid]={'case_id':cid}
        if len(hits)>16:raise ValueError('too many cases')
        q.update(cases=list(hits.values()),executor=True,manual=kind=='manual')
        save_lookup(ref,q,prior)
    elif packet['kind']=='result' and prior and kind=='manual':
        data=packet['result']
        if data.get('ref')!=ref or data.get('terminal') is not True or data.get('round_finished') is not True:
            raise ValueError('terminal')
        if not rm.clean(data.get('solution',{}).get('verification')) or _UNSAFE.search(json.dumps(data['solution'],ensure_ascii=False)):
            raise ValueError('verification')
        rm.record_outcome(dict(ref=ref,phase='repair',manual=True),data)
        if not rm.read_event('outcome',ref):raise ValueError('missing')
    else:
        raise ValueError('automatic results require the original dispatcher')
    return {'ok':True}

def save_lookup(ref,q,prior):
    q['first_seen']=(prior or {}).get('first_seen',time.time())
    rm.store('lookup',ref,q,replace=True,stamp=q['first_seen'])
    # A delayed offline lookup may follow a final automatic receipt.
    if not q.get('manual'):
        with closing(sqlite3.connect(rm.STATE.as_uri()+'?mode=ro',uri=True,timeout=1)) as db:
            db.row_factory=sqlite3.Row
            import repair_dispatch
            repair_dispatch.replay_lookup(db,ref)

class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(6)
        super().setup()
    def handle(self):
        # Tailnet TLS terminated at Serve; use the actual PROXY v1 address, not HTTP headers.
        self.source='api'
        if self.server.server_port==PORT:
            parts=self.rfile.readline(128).decode('ascii').split()
            if len(parts)!=6 or parts[:2]!=['PROXY','TCP4'] or parts[3]!='100.92.193.79' or parts[2] not in PEERS:
                return
            self.source=PEERS[parts[2]]
        super().handle()
    def log_message(self,*args):pass
    def reply(self,value,code=200):
        raw=isinstance(value,bytes)
        data=value if raw else json.dumps(value,ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header('Content-Type','application/zip' if raw else 'application/json; charset=utf-8')
        self.send_header('Cache-Control','no-store')
        self.send_header('Content-Length',str(len(data)))
        self.end_headers()
        self.wfile.write(data)
    def do_GET(self):
        if self.path=='/v1/bundle':return self.reply(package())
        if self.path=='/v1/catalog':return self.reply(dict(snapshot(),source=self.source))
        self.reply({},404)
    def do_POST(self):
        try:
            length=int(self.headers.get('Content-Length',0))
            if self.path!='/v1/event' or not 0<length<=16000:raise ValueError('size')
            body=json.loads(self.rfile.read(length))
            with LOCK:
                answer=ingest(self.source,body)
        except (ValueError,TypeError,KeyError,AttributeError):
            self.reply({'ok':False},400)
            return
        self.reply(answer)

class Server(ThreadingHTTPServer):
    slots=threading.BoundedSemaphore(8)
    def process_request(self,s,a):
        if not self.slots.acquire(False):
            return self.shutdown_request(s)
        try:super().process_request(s,a)
        except Exception:
            self.slots.release()
            raise
    def process_request_thread(self,*args):
        try:super().process_request_thread(*args)
        finally:self.slots.release()
    def handle_error(self,*args):logging.warning('connection closed without complete reply')

if __name__=='__main__':
    logging.basicConfig(filename=rm.HOME/'hub.log',encoding='utf8',level=logging.INFO)
    with Server(('127.0.0.1',PORT),Handler) as server, Server(('127.0.0.1',PORT+1),Handler) as local:
        snapshot()
        threading.Thread(target=refresh,daemon=True).start()
        threading.Thread(target=local.serve_forever,daemon=True).start()
        logging.info('Starting repair catalog v1')
        server.serve_forever()
