"""D's current AI Link dispatch may check its own live reservation. No writes."""
import hashlib
import ipaddress
import json
import logging
import re
import sqlite3
import socket
import sys
import time
import threading
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import cd_wire
import storage
BASE = Path(__file__).resolve().parent
RUNTIME = BASE / "runtime/unknown-watch"
ENV = BASE.parent / "config/local/task-db.env"
sys.path.insert(0,str(BASE.parent / "ai-link/fixed-backfill/d"))
import d_catalog

INSTANCE = "67faaf47983720a5"
CLIENT = "rpa-d.tail909826.ts.net"
SERVER = "laptop-p1k1lsa6.tail909826.ts.net"
KEYS = ('source','ref','scope','period_type','cd_targets','d_batch','range_batch',
        'shopee_batch','paired_batch','d_collection','d_exclusive','baseline_reported')
FIELDS = {'ref':32,'scope_hash':64,'nonce':32,'instance':16}


def valid(payload):
    return (type(payload) is dict and set(payload)==set(FIELDS)
            and payload['instance']==INSTANCE and all(
                type(payload[k]) is str and len(payload[k])==n and
                re.fullmatch('[0-9a-f]+',payload[k]) for k,n in FIELDS.items()))


def fingerprint(req):
    body=json.dumps({k:req.get(k) for k in KEYS},ensure_ascii=False,
                    separators=(',',':'),sort_keys=True).encode()
    return hashlib.sha256(body).hexdigest()


def dispatched(db,payload,now):
    row=db.execute("""SELECT d.receipt,g.ledger FROM dispatch d JOIN eligible_gap g ON g.id=d.gap_id
         WHERE d.id=? AND d.phase='execute' AND g.source='rpa_D' AND g.state='assigned'
         AND d.machine LIKE 'rpa_D%'""",(payload['ref'],)).fetchone()
    if not row:
        return None
    rec=json.loads(row[0])
    req=rec['req']
    if (rec.get('guard') is not True or rec.get('submission_started') is not True or rec.get('cd_handoff')
        or rec.get('launch_pending') is not True or rec.get('receiver')!='rpa_D'
        or (rec.get('execution_watch') or {}).get('stop_requested')
        or any(rec.get(k) for k in ('observed_end','receiver_failure','audit','audit_needed'))
        or rec.get('task_expired') or rec.get('result') or req.get('cd_exception')
        or req.get('ref')!=payload['ref'] or req.get('cd_handoff')
        or req.get('cd_direct')!=cd_wire.VERSION or req.get('source')!='rpa_D'
        or req['scope']['ledger_id']!=row[1] or cd_wire.exception(req)):
        return None
    wire=cd_wire.unpack(json.loads(cd_wire.pack(req)),'rpa_D',now)
    if fingerprint(wire)!=payload['scope_hash']:
        return None
    for gap_id,ledger in cd_wire.members(wire):
        member=db.execute("""SELECT payload FROM eligible_gap WHERE id=? AND ledger=?
            AND source='rpa_D' AND state IN ('assigned','waiting')""",(gap_id,ledger)).fetchone()
        if not member:
            return None
        item=json.loads(member[0])
        target=next(t for t in wire['cd_targets'] if t['ledger_id']==ledger)
        if (item['state']!='UNKNOWN' or item['id']!=ledger or item['period']!=target['business_day']
            or item['table_name']!=target['table'] or item['job_code']!=target['job_code']
            or item['account_name']!=target['account_name']
            or str(item['reported_at'])!=target['baseline_reported']):
            return None
    return wire


def matches(conn,req):
    scope=req['scope']
    # Instance and reservation are observed together. A missing row never grants access.
    rows=storage.query(conn,"""SELECT LEFT(SHA2(@@server_uuid,256),16) AS instance,
        id,source_type,job_code,table_name,account_id,account_name,shop_code,period,state,
        active,worker_id,started_at,native_spec,message
        FROM d_root_project_task_db.availability_backfill_job
        WHERE active=1 AND (id=%s OR (source_type='rpa_D' AND (table_name=%s OR job_code=%s))) LIMIT 2""",
        (req['ref'],scope['table'],scope['job_code']))
    return len(rows)==1 and rows[0]['instance']==INSTANCE and d_catalog._reservation(req,rows)


def allowed(payload):
    if not valid(payload):
        return False
    path=RUNTIME/'state.sqlite3'
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=1)) as db:
        req=dispatched(db,payload,time.time())
        if req is None:
            return False
        with closing(storage.connect(ENV,readonly=True)) as conn:
            if not matches(conn,req):
                return False
            # The acknowledgement can set the execution clock between reads.
            # dispatched validates both clocks and the exact scope on each read.
            second=dispatched(db,payload,time.time())
            return second is not None and stable(second)==stable(req)


def stable(wire):
    return {k:v for k,v in wire.items() if k not in ('task_deadline','episode_until')}


node_verified_at = None


def refresh_identity():
    global node_verified_at
    while True:
        try:
            good=(socket.gethostbyname(CLIENT)=='100.96.17.33'
                  and socket.gethostbyname(SERVER)=='100.92.193.79')
            node_verified_at=time.monotonic() if good else None
        except Exception:
            node_verified_at=None
        time.sleep(30)


def peer(line):
    # Only Tailscale Serve's proxy protocol v1 is accepted. Ignore HTTP identity headers.
    if not line.endswith(b'\r\n') or len(line)>108:
        return False
    label,ver,src,dst,sport,dport=line[:-2].decode('ascii').split(' ')
    # Serve reports the local forward target port here, not the external TLS port.
    if (label!='PROXY' or ver not in ('TCP4','TCP6') or not sport.isdigit() or dport!='18943'
        or src not in ('100.96.17.33','fd7a:115c:a1e0::7734:1123')
        or dst not in ('100.92.193.79','fd7a:115c:a1e0::7434:c150')):
        return False
    ipaddress.ip_address(src)
    stamp=node_verified_at
    return stamp is not None and 0 <= time.monotonic()-stamp < 60


class Server(ThreadingHTTPServer):
    def __init__(self,*args):
        self.slots=threading.BoundedSemaphore(5)
        super().__init__(*args)
    def process_request(self,request,address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request,address)
        except Exception:
            self.slots.release()
            raise
    def process_request_thread(self,request,address):
        try:
            super().process_request_thread(request,address)
        finally:
            self.slots.release()


class Handler(BaseHTTPRequestHandler):
    timeout=5
    def log_message(self,*args):
        pass
    def handle(self):
        try:
            header=self.rfile.readline(109)
            if self.client_address[0]=='127.0.0.1' and peer(header):
                return super().handle()
            parts=header.strip().split()
            if len(parts)==6 and parts[0]==b'PROXY':
                logging.warning("rejected proxy peer is_d=%s is_controller=%s tls_port=%s binding=%s",
                    parts[2] in (b'100.96.17.33',b'fd7a:115c:a1e0::7734:1123'),
                    parts[3] in (b'100.92.193.79',b'fd7a:115c:a1e0::7434:c150'),
                    int(parts[5]) if parts[5].isdigit() else 'invalid',node_verified_at is not None)
            else:
                logging.warning("missing proxy header")
        except Exception as err:
            logging.warning("request closed %s",type(err).__name__)
    def do_POST(self):
        start=time.monotonic()
        if (self.path!='/d/held' or self.headers.get('Transfer-Encoding')
                or len(self.headers.get_all('Content-Length',[]))!=1
                or not self.headers['Content-Length'].isdigit()
                or not 1<=int(self.headers['Content-Length'])<=512):
            self.send_error(400)
            return
        status=403
        reply={'held':False}
        ref='-'
        try:
            payload=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            if valid(payload):
                ref=payload['ref']
                if allowed(payload) and time.monotonic()-start<4:
                    reply=dict(payload,held=True)
                    status=200
        except Exception as err:
            logging.warning("read rejected %s",type(err).__name__)
        data=json.dumps(reply,separators=(',',':')).encode()
        logging.info("node=D ref=%s status=%d ms=%.0f",ref,status,1000*(time.monotonic()-start))
        self.send_response(status)
        self.send_header("Content-Type","application/json")
        self.send_header("Cache-Control","no-store")
        self.send_header("Content-Length",str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__=='__main__':
    logging.basicConfig(filename=RUNTIME/'d-occupancy.log',format='%(asctime)s %(message)s',level=logging.INFO)
    if socket.gethostname().lower()!=SERVER.split('.')[0]:
        raise SystemExit('wrong controller')
    with Server(('127.0.0.1',18943),Handler) as server:
        threading.Thread(target=refresh_identity,daemon=True).start()
        logging.info("started D live occupancy")
        server.serve_forever()
