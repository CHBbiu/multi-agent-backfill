"""Read complete source receipts without treating transport previews as business evidence."""
import hashlib
import json
import re

MAX_BYTES=8*1024*1024


def request_status(client,peer,request_id):
    response=client.tool('request_status',request_id=request_id)
    if response.get('status')!='uncertain' or response.get('result'):
        return response
    recovered=client.tool('list_sessions',peer=peer,cursor='request:v1:'+request_id,limit=1)
    info=recovered.get('result') or {}
    entry=info.get('admission') or {}
    result=entry.get('result') or {}
    if (recovered.get('status')=='completed' and not recovered.get('is_error')
            and entry.get('protocol')=='apb.admission.v1' and entry.get('evidence_kind')=='agent_turn'
            and entry.get('request')==request_id and entry.get('workspace')=='rpa' and entry.get('state')=='accepted'
            and isinstance(entry.get('session_id'),str) and result.get('session_id')==entry['session_id']):
        return dict(response,status='completed',is_error=False,result=result,admission_recovered=True)
    return response


def complete_receipt(call,name,args,response):
    if name!='read_session': return response
    info=response.get('result')
    if not isinstance(info,dict): return response
    final=info.get('last_result')
    if not isinstance(final,dict) or 'receipt' not in final: return response
    meta=final['receipt']
    if not isinstance(meta,dict) or meta.get('protocol')!='apb.receipt.v1':
        raise ValueError('unknown receipt protocol')
    turn,digest,length,size=(meta.get(k) for k in ('turn','sha256','chars','bytes'))
    if (type(turn) is not int or turn<1 or not isinstance(digest,str) or not re.fullmatch('[0-9a-f]{64}',digest)
            or type(length) is not int or type(size) is not int or not 0<length<=size<=MAX_BYTES
            or info.get('session_id')!=args.get('session_id')):
        raise ValueError('invalid receipt descriptor')
    if info.get('status') not in {'idle','stopped','completed'} or info.get('queued') or info.get('turns')!=turn:
        raise ValueError('receipt is not the current terminal turn')
    cursor=meta.get('cursor')
    if cursor!=f'receipt:v1:{turn}:0:{digest}': raise ValueError('invalid initial receipt cursor')
    parts=[]; offset=0
    while cursor:
        if len(parts)>=4096: raise ValueError('receipt page limit')
        packet=call('read_session',peer=args['peer'],session_id=args['session_id'],cursor=cursor,limit=1)
        page_info=packet.get('result') or {}
        page=page_info.get('receipt') or {}
        if (packet.get('status')!='completed' or packet.get('is_error')
                or page_info.get('session_id')!=args['session_id'] or page.get('protocol')!='apb.receipt.v1'
                or any(page.get(k)!=meta[k] for k in ('turn','sha256','chars','bytes'))
                or page.get('offset')!=offset or not isinstance(page.get('text'),str) or not page['text']):
            raise ValueError('receipt page missing or mismatched')
        parts.append(page['text']); offset+=len(page['text'])
        if offset>length: raise ValueError('receipt length exceeded')
        expected=f'receipt:v1:{turn}:{offset}:{digest}' if offset<length else None
        if page.get('next_cursor')!=expected: raise ValueError('receipt cursor mismatch')
        cursor=expected
    text=''.join(parts)
    raw=text.encode('utf-8')
    if len(raw)!=size or hashlib.sha256(raw).hexdigest()!=digest:
        raise ValueError('receipt integrity failure')
    formal=json.loads(text)
    if not isinstance(formal,dict) or type(formal.get('is_error')) is not bool or not isinstance(formal.get('result'),str):
        raise ValueError('invalid formal receipt')
    return dict(response,result=dict(info,last_result=formal,receipt_verified={'turn':turn,'sha256':digest}))
