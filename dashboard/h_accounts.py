"""H account identifiers used for routing, never for accepting the result."""
import zlib

from routes import VIP
from storage import TARGET_DB, get_worker, query


SCOPES = {f'kuaishou_agent_account_{s}_daily':s for s in ('full_site','non_full_site')}


def ks_key(scope, agent):
    return -(zlib.crc32(f'kuaishou/{scope}/agent/{agent}'.encode('utf-8')) % 2_000_000_000 + 1)


def ks_scope(row):
    if row.get('source_type')=='rpa_H' and row.get('job_code')=='kuaishou-agent-account-analysis':
        return SCOPES.get(row['table_name'].split('.')[-1])


def matches_ks(row,agent):
    scope=ks_scope(row)
    return bool(scope and str(agent).isascii() and str(agent).isdigit()
                and ks_key(scope,agent)==row.get('account_id'))


def routing(conn,row):
    if row.get('source_type')!='rpa_H':
        return
    if row.get('job_code')==VIP.task and row['table_name'].split('.')[-1]==VIP.table:
        routes=get_worker(conn,'rpa_H')['routes']
        item=routes.get(VIP.task,{}).get('accounts',{}).get(str(row.get('account_id')), {})
        if item.get('target') and item.get('shop') and item.get('name')==row.get('account_name'):
            return dict(shop=item['shop'],advertiser_id=item['target'])
    scope=ks_scope(row)
    if scope:
        # Scope is part of the synthetic ID. Two agencies can share the same name.
        candidates=query(conn,f"""SELECT DISTINCT agent_id FROM {TARGET_DB}.kuaishou_agent_account_analysis_batch
            WHERE scope=%s AND agent_name=%s AND report_date BETWEEN DATE_SUB(%s,INTERVAL 30 DAY) AND %s""",
            (scope,row.get('account_name'),row['period'],row['period']))
        agents={str(item['agent_id']) for item in candidates if matches_ks(row,item['agent_id'])}
        if len(agents)==1:
            return dict(scope=scope,agent_id=agents.pop())
