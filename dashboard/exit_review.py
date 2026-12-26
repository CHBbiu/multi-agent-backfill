"""Read a terminal original relay receipt. No launch, stop, release or result adjudication."""
from contextlib import closing
import json
import sqlite3
import subprocess
import time

import agent_check
import resource_exit
import source_receipts
import tracking_scope
import unknown_agent


FLAGS = ('exited','no_queue','no_process','no_lock','no_download','no_write','no_deploy','no_rollback')
PENDING = ('pending_acceptance','pending_download','download_active','rollback_pending','pending_rollback',
           'restore_pending','unfinished_commands','pending_transaction','delayed_retry','pending_export',
           'waiting_rollback','pending_deployment','download_pending','write_pending')


def _original(db,packet,now):
    req=packet['req']
    if (req.get('pilot') or req.get('source') not in {'rpa_C','rpa_D','rpa_G','rpa_H','rpa_I','rpa_J','rpa_K'}
            or req.get('phase') not in unknown_agent.OWNER_PHASES
            or any(not isinstance(packet.get(k),str) or not packet[k].strip()
                   for k in ('receiver','session','request_id'))
            or type(packet.get('observed_end')) not in (int,float)
            or packet.get('restatement_turn') or packet.get('restatement_pending') or packet.get('late_original')
            or (packet.get('audit') and packet['audit'].get('read_finished') is not True)
            or packet.get('source_active') or packet['receiver'] not in resource_exit.receivers(req['source'])
            or (packet.get('j_uu') or {}).get('committed') or tracking_scope.live(packet)):
        return None
    # eligible_gap includes the controller's source, table and account pauses.
    row=db.execute("""SELECT d.created,d.receipt,d.gap_id FROM dispatch d
        JOIN eligible_gap g ON g.id=d.gap_id JOIN task_clock t ON t.gap_id=d.gap_id
        WHERE d.id=? AND d.machine='tracking:'||d.id AND g.source=? AND d.phase=?
          AND t.deadline<=? AND g.ledger=? AND g.tbl=?""",
        (req['ref'],req['source'],req['phase'],now,req['scope']['ledger_id'],req['scope']['table'])).fetchone()
    if (not row or not 0<row[0]<=packet['observed_end']<=now+30
            or json.loads(row[1])!=packet):
        return None
    return tuple(row)


def _turn(packet):
    req=packet['req']
    peer=packet['receiver']
    previous=unknown_agent.owner_turn(req,peer)
    if req.get('temu_owner') and packet.get('temu_delivery'):
        previous=dict(session_id=packet['temu_delivery']['session'],turns=1)
    if previous and previous['session_id']!=packet['session']:
        return None
    turn=previous['turns']+1 if previous else 1
    watch=packet.get('execution_watch')
    if watch and (watch.get('session')!=packet['session'] or watch.get('ref')!=req['ref']
                  or type(watch.get('turn')) is not int or watch['turn']!=turn):
        return None
    saved=packet.get('source_turn')
    if saved and (saved.get('peer')!=peer or saved.get('session_id')!=packet['session']
                  or type(saved.get('turns')) is not int or saved['turns']<turn):
        return None
    return turn


def _response(response):
    if (response.get('status')=='completed' and not response.get('is_error') and not response.get('error')
            and isinstance(response.get('result'),dict) and not response['result'].get('error')):
        return response['result']
    return None


def _read(packet,turn):
    target=unknown_agent.remote_target(packet['req'])
    if not target or target[0]!=packet['receiver']:
        return None
    peer,config=target
    sid,rid=packet['session'],packet['request_id']
    with closing(agent_check.StdioLink(config)) as client:
        client.initialize()
        with agent_check.original_probe_read(dict(packet,slow_read=False),time.time()+15):
            admission=source_receipts.request_status(client,peer,rid)
            accepted=_response(admission)
            if (not accepted or admission.get('id')!=rid or accepted.get('session_id')!=sid
                    or admission.get('peer',peer)!=peer or accepted.get('peer',peer)!=peer
                    or accepted.get('request_id',rid)!=rid):
                return None
            response=client.tool('read_session',peer=peer,session_id=sid,limit=1)
            info=_response(response)
    if (not info or response.get('peer',peer)!=peer or info.get('peer',peer)!=peer or info.get('session_id')!=sid
            or info.get('status') not in ('idle','completed','stopped')
            or type(info.get('queued')) is not int or info['queued']!=0
            or type(info.get('turns')) is not int or info['turns']<turn
            or info.get('unfinished_commands') or info.get('queue_count') or tracking_scope.live(info)):
        return None
    final=info.get('last_result') or {}
    if (final.get('is_error') is not False or final.get('exit_code',0)!=0 or final.get('error')
            or not isinstance(final.get('result'),str)):
        return None
    # Never extract arbitrary JSON fragments from progress text or prior assistant events.
    text=final['result'].strip()
    fence=chr(96)*3
    if text.startswith(fence) and text.endswith(fence):
        head,_,body=text.partition('\n')
        if head.lower() not in (fence,fence+'json'):
            return None
        text=body[:-3]
    try:
        answer=json.loads(text)
    except (TypeError,ValueError):
        return None
    successor=info['turns']>turn
    if successor:
        # A later turn is accepted only when the source explicitly marks it as
        # a read-only continuation of this exact request.  This supports safe
        # exit checks after the original turn timed out while rejecting an
        # unrelated later session message.
        if (answer.get('continuation_proof') is not True
                or answer.get('observation_only') is not True
                or answer.get('status')!='wait'
                or answer.get('ref')!=packet['req']['ref']
                or answer.get('original_ref')!=packet['req']['ref']
                or answer.get('session')!=sid
                or answer.get('original_session')!=sid
                or answer.get('request_id')!=rid
                or answer.get('source')!=packet['req']['source']
                or answer.get('source_type',packet['req']['source'])!=packet['req']['source']
                or answer.get('scope')!=packet['req']['scope']
                or not isinstance(answer.get('exit_proof'),dict)):
            return None
    elif (final.get('request_id',rid)!=rid or final.get('turn',turn)!=turn):
        return None
    return answer


def _clear(record):
    return (isinstance(record,dict) and not tracking_scope.live(record)
            and record.get('status') not in ('running','queued','starting','processing','in_progress')
            and not any(record.get(k) for k in PENDING)
            and all(record.get(k,True) is True for k in (*FLAGS,*resource_exit.QUIET,'no_pending_export')))


def _proof(packet,answer,created,now):
    req=packet['req']
    key=dict(ref=req['ref'],source=req['source'],session=packet['session'])
    if (not _clear(answer) or answer.get('ref')!=key['ref']
            or not _clear(packet.get('result') or {}) or not _clear(packet)
            or any(answer.get(k,v)!=v for k,v in key.items())
            or answer.get('source_type',key['source'])!=key['source']
            or answer.get('original_ref',key['ref'])!=key['ref']
            or answer.get('scope',req['scope'])!=req['scope']):
        return None
    proof=answer.get('exit_proof')
    if 'exit_proof' in answer:
        if answer.get('continuation_proof') is True and isinstance(proof,dict):
            # A read-only continuation may repeat the proof body without its
            # binding fields.  The outer continuation has already been bound
            # to the original request, so fill only missing identities here.
            proof=dict(proof)
            for field in ('ref','source','session','request_id','scope'):
                if field not in proof and field in answer:
                    proof[field]=answer[field]
        if (not _clear(proof) or any(proof.get(k)!=v for k,v in key.items())
                or any(proof.get(k) is not True for k in FLAGS)):
            return None
    else:
        # The old resource_exit contract alone allowed unresolved remote exports.
        # Require explicit download and rollback clearance as well as the exact job.
        proof=answer.get('resource_exit')
        if (not _clear(proof) or proof.get('scope')!=req['scope'] or proof.get('ref')!=key['ref']
                or proof.get('session')!=key['session'] or proof.get('source_type')!=key['source']
                or not isinstance(proof.get('evidence'),list) or not proof['evidence']
                or not all(isinstance(v,str) and v.strip() for v in proof['evidence'])
                or any(proof.get(k) is not True for k in (*resource_exit.QUIET,'no_pending_export',
                                                        'no_download','no_rollback'))):
            return None
    checked=proof.get('checked_at')
    since=(packet.get('execution_watch') or {}).get('since') or created
    run=(packet.get('result') or {}).get('run_id') or answer.get('run_id')
    if (run and (answer.get('run_id',run)!=run or proof.get('run_id',answer.get('run_id'))!=run)):
        return None
    if (type(checked) not in (int,float) or not max(created,since-30)<=checked<=now+30
            or any(item.get('request_id',packet['request_id'])!=packet['request_id']
                   or item.get('original_session',packet['session'])!=packet['session']
                   or item.get('source_type',req['source'])!=req['source']
                   or item.get('scope',req['scope'])!=req['scope'] for item in (answer,proof))
            or proof.get('source',req['source'])!=req['source']):
        return None
    return dict(key,checked_at=checked,**dict.fromkeys(FLAGS,True))


def check(db,packet,now):
    """Return only verified exit fields. The caller retains ownership of the reservation."""
    try:
        if db.in_transaction:
            return None
        row=_original(db,packet,now)
        turn=_turn(packet) if row else None
        if not turn:
            return None
        proof=_proof(packet,_read(packet,turn),row[0],now)
        if proof and _original(db,packet,now)==row:
            return proof
    except (agent_check.AgentError,OSError,ValueError,TypeError,KeyError,IndexError,AttributeError,
            RecursionError,sqlite3.Error,subprocess.SubprocessError):
        pass
    return None
