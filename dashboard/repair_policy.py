"""User-requested deferral of broadcaster/non-broadcaster order attribution fixes."""
import re

DEFERRED_REASON = '达播／非达播订单尚未归属，按用户要求暂缓修改相关业务代码'
SOURCE_RULE = ('用户已要求暂缓达播／非达播对应订单未归属成功这类问题的业务代码修复。'
               '遇到该问题保留真实未归属状态和核查证据，不改相关业务代码，不报告已修复；'
               '其他独立故障、正常采集和写入不受影响。')


def attribution_deferred(table, reason):
    text = str(reason or '').lower()
    explicit = re.search(r'(?:非?达播|达人直播|非达人直播)', text)
    unmatched = re.search(r'未.*归属|归属.*(?:失败|未成功|不完整)|unattributed|attribution_incomplete|waiting_for_original', text)
    known = str(table or '').split('.')[-1] == 'kuaishou_after_sale_rpa_detail'
    known_code = re.search(r'\b(?:attribution_incomplete|waiting_for_original|upstream_original_missing)\b', text)
    return bool(explicit and unmatched or known and known_code)


def repair_deferred(row, previous, phase):
    if phase not in {'prepare_repair', 'repair'}:
        return False
    result = previous.get('result') or {}
    reason = ' '.join(str(x or '') for x in (row.get('reason'), result.get('reason'), result.get('reason_code')))
    if (row.get('source_type') == 'rpa_H'
            and str(row.get('table_name') or '').split('.')[-1] == 'taobao_affiliate_order_detail'
            and re.search(r'\battribution_incomplete\b', reason, re.I)):
        return True
    return attribution_deferred(row.get('table_name'), reason)
