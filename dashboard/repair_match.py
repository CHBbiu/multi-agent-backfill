"""Pure, dependency-free repair matching. Runs on the executing PC."""
import hashlib
import json
import re

def clean_reason(value):
    value = str(value or '')
    value = re.sub(r'(?i)(?:https?|mysql(?:\+\w+)?)://[^\s;]+', '[链接]', value)
    value = re.sub(r'(?i)(password|token|authorization|cookie|secret|sessionkey)(\s*[:=]\s*)[^\s;,]+',
                   r'\1\2[已隐藏]', value)
    return value[:450]


def shared_text(value, limit=320):
    text = str(value or '')
    text = re.sub(r'(?i)\bbearer\s+[^\s,;]+', 'Bearer [已隐藏]', text)
    text = re.sub(r'(?i)\b(api[_-]?key|session[_-]?key|access[_-]?token|authorization|password|secret|cookie)'
                  r"""["']?\s*[:=]\s*["']?[^ \r\n,;"']+""", r'\1=[已隐藏]', text)
    text = clean_reason(text)
    # Keep credentials, account identifiers, raw payloads and local paths out of shared notes.
    text = re.sub(r'(?i)(?:[a-z]:[\\/]|\\\\)[^\s,，;；]+', '[本机路径]', text)
    text = re.sub(r'(?<!\w)[0-9a-fA-F]{24,}(?!\w)|\b\d{7,}\b', '[标识]', text)
    return ' '.join(text.split())[:limit]


def symptom(req):
    reason = clean_reason(req.get('reason')).casefold()
    reason = re.sub(r'(?:^|[;\s])(?:run_id|batch)=[^;\s]+[;\s]*', ' ', reason)
    reason = re.sub(r'\d{4}-\d{2}-\d{2}|\b\d+/\d+\b', '#', reason)
    return shared_text(reason, 180).strip('; ')


# Technical terms, never machine identities or access rights.
TECH = {
    '文件完整性': r'下载不完整|临时文件|下载完成|文件大小|文件损坏|crdownload|badzipfile|文件截断',
    '编码与表头': r'表头|字节序|utf-?8|编码异常|乱码|\bbom\b|unicode(?:en|de)codeerror',
    '分页终止': r'分页|短页|末页|翻页|游标|跨页(?:重复|遗漏|缺失|去重)|page[_ ]?(size|index|num)',
    '页面状态': r'选择器|页面定位|元素定位|页面切换|页签|控件|标签页|页面预检|页面渲染|页面加载|筛选菜单|筛选.{0,8}(滞后|未更新)|locator|selector',
    '会话恢复': r'附加浏览器|浏览器附加|会话恢复|会话过期|登录态|自动登录|紫鸟连接|websocket|\bcdp\b|调试端口',
    '幂等写入': r'幂等|删后重插|先删后插|删除后重|写入冲突|重复键|并发更新|增量写入|差异更新|并发写入|按业务键更新|upsert|duplicate entry|write_mode_conflict',
    '日期边界': r'跨天|跨日|日期边界|时区|自然日|跨月|日期范围|业务日期偏移',
    '表结构': r'缺表|缺少.{0,12}表[，。]|表不存在|缺少字段|列不存在|unknown column|no such table|doesn.t exist',
    '回执校验': r'回执丢失|回执解析|错误归因|覆盖.{0,6}台账|上报覆盖|错报|误报|误判为空|状态覆盖|补报|上报保护|回执缺失|误覆盖|汇总回执',
}
FAMILIES = {
    'tiktok': ('tiktok','ttus','ttvn','ttshop','tiktokshop'),
    'alibaba': ('taobao','tmall','qianniu','alimama','ali_ud','tb'),
    'xhs': ('xhs','xiaohongshu'), 'pdd': ('pdd','pinduoduo'),
    'wechat': ('wechat','weixin','wecom'), 'jd': ('jd','jingdong'),
    'shopee': ('shopee',), 'amazon': ('amazon',), 'temu': ('temu',),
    'douyin': ('douyin','qianchuan','dy'), 'kuaishou': ('kuaishou','ks'),
    'dewu': ('dewu',), 'pupu': ('pupu',), 'vip': ('vip','vipshop'),
}


def clean(value, limit=260):
    if not isinstance(value, str):
        return ''
    v = re.sub(r'(?i)(?:密码|口令|验证码|手机号|账号(?:名|编号)?|账户编号|cookie|secret|api[_ -]?key|authorization|token|password|account[_ -]?(?:id|name)|session[_ -]?(?:id|key))["\s]*[:=：]\s*[^，；。\n]+', '[已隐藏]', value)
    v = re.sub(r'[\w.+-]+@[\w.-]+\.\w+|(?<![a-zA-Z])\d{7,}|\b(?:\d{1,3}\.){3}\d{1,3}\b', '[标识]', v)
    v = re.sub(r'(?i)(?:^|\s)/(?:home|users|root|var|opt|tmp)/\S+|[a-z]:[\\/][^，。；\n]*', '[本机路径]', v)
    return shared_text(v, limit).replace('<','＜').replace('>','＞')


def digest(*parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False, sort_keys=True).encode()).hexdigest()[:32]


def comparable(value):
    # Keep old case IDs and original diagnostics. Ignore only the queue envelope.
    return re.sub(r'^(?:task_failed|dead|retryable)(?:\s*[:：]\s*(?:task_failed|dead|retryable))*\s*[:：]\s*', '', value, flags=re.I)


def signature(value):
    # Strip only the variable display name in this diagnostic, never the
    # production account, shop-ID comparison or other failure types.
    value = re.sub(r'(实际登录店铺与名单不符)\s*[：:]\s*[^；;，,\r\n]+',r'\1',str(value or ''))
    return clean(symptom({'reason': value}), 180)


def tags(text):
    return sorted(key for key, pattern in TECH.items() if re.search(pattern, text, re.I))


def platform(table):
    name = table.casefold().split('.')[-1]
    return next((f for f, prefixes in FAMILIES.items() if any(
        name == p or name.startswith(p+'_') for p in prefixes)), '')


def info(req):
    scope = req.get('scope') or {}
    table = scope.get('table') or scope.get('table_name') or req.get('table') or ''
    prev = req.get('previous') or {}
    res = prev.get('result') or {}
    evidence = [prev.get('defect_evidence'),res.get('defect_evidence'),res.get('reason'),res.get('reason_code'),req.get('reason')]
    # A later repair may already have passed the menu and now fail while
    # paging. Exclude that resolved checkpoint from the technical keywords.
    text = json.dumps(evidence,ensure_ascii=False,default=str)[:6000]
    text = re.sub(r'(?:已通过|已成功通过|已解决)(?:了)?(?:状态)?筛选菜单', '', text)
    return dict(source=clean(req.get('source'),40), table=clean(table.split('.')[-1].lower(),110),
                reason=signature(req.get('reason')), ledger=scope.get('ledger_id') or req.get('ledger'),
                tags=tags(text))


def rank(query, catalog):
    """Rank by scope first, then evidence. Never use platform alone across tables."""
    table, sig, features = query['table'],query['reason'],set(query['tags'])
    family = platform(table)
    found = []
    for c in catalog:
        if c['status'] in ('已失效','待优化') or not c.get('published'):
            continue
        exact = bool(comparable(sig)) and comparable(sig) == comparable(c['reason'])
        common = features.intersection(c['tags'])
        same = table == c['table']
        if same and (exact or common):
            level = '同表同异常' if exact else '同表同类缺陷'
            priority = 0 if exact else 1
        elif common and family and family == platform(c['table']):
            priority,level = 2,'同平台同类缺陷'
        elif common:
            priority,level = 3,'跨平台技术参考'
        else:
            continue
        weight = {'优质经验':3,'已验证':2,'待验证':1}.get(c['status'],0)
        # A verification step may mention pagination or locking even when
        # the actual failure had nothing to do with that mechanism.
        focus=features.intersection(tags(c['cause']+' '+c['reason']))
        if not same and not focus and c['level']!='通用':
            continue
        found.append(((priority,-len(focus),-weight,-len(common),-c['success'], -c['time'], c['case_id']), level,c))
    return sorted(found)


