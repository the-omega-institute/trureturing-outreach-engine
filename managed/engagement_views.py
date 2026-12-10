"""Read-only register validation/rendering for Python-only coverage jobs.

This compatibility reader mirrors the Rust register contract. Scheduling, patches
and persistence policy remain in Rust; parity tests bind this reader to it.
"""
from datetime import date, datetime, timezone
import re

from .queue import require

TABLES = ('citations', 'collaborations')
MISSING = 2**63 - 1
TIMESTAMP = re.compile(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])')


def day(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', value):
        return None
    try:
        return date.fromisoformat(value).toordinal()
    except ValueError:
        return None


def instant(value):
    if day(value) is not None:
        return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
    if isinstance(value, str) and TIMESTAMP.fullmatch(value):
        try:
            return datetime.fromisoformat(value.replace('Z', '+00:00'))
        except (ValueError, OverflowError):
            pass
    return None


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def validate(tables):
    require(isinstance(tables, dict), 'Invalid engagement tables')
    contacts = {r['id'] for r in tables.get('contacts', {}).get('contacts', [])}
    counts = dict.fromkeys(TABLES, 0)
    for name in TABLES:
        if name not in tables:
            continue
        table = tables[name]
        require(isinstance(table, dict) and type(table.get('schema_version')) is int
                and table['schema_version'] == 1 and isinstance(table.get(name), list),
                'Invalid engagement table schema_version or rows')
        ids = set()
        for row in table[name]:
            require(isinstance(row, dict) and isinstance(row.get('id'), str)
                    and re.fullmatch(r'(cit|collab)-[a-z0-9-]{1,80}', row['id']),
                    'Invalid engagement row id')
            require(row['id'] not in ids, 'Duplicate engagement row id')
            ids.add(row['id'])
            for key in ('contact_ids', 'ball', 'waiting_since', 'deadline', 'deadline_evidence',
                        'evidence', 'next_action', 'updated_at'):
                require(key in row, 'Missing engagement field: ' + key)
            require(row['ball'] in ('us', 'them', 'none'), 'Invalid engagement ball')
            contact_ids = row['contact_ids']
            require(isinstance(contact_ids, list), 'Invalid engagement contact_ids')
            seen = set()
            for identity in contact_ids:
                require(nonempty(identity) and identity not in seen, 'Invalid or duplicate engagement contact id')
                seen.add(identity)
                require('contacts' not in tables or identity in contacts, 'Unknown engagement contact id')
            for key in ('waiting_since', 'deadline'):
                require(row[key] is None or day(row[key]) is not None, 'Invalid engagement ISO date')
            require(row['ball'] != 'us' or day(row['waiting_since']) is not None,
                    'Our engagement needs waiting_since')
            require(row['deadline_evidence'] is None or isinstance(row['deadline_evidence'], str),
                    'Invalid engagement deadline evidence')
            require(row['deadline'] is None or nonempty(row['deadline_evidence']),
                    'Engagement deadline requires evidence')
            require(isinstance(row['evidence'], list) and bool(row['evidence'])
                    and all(nonempty(v) for v in row['evidence']), 'Engagement requires evidence references')
            require(isinstance(row['next_action'], str) and instant(row['updated_at']) is not None,
                    'Invalid engagement next_action or updated_at')
            for key in ('thread_id', 'conversation_id'):
                require(key not in row or nonempty(row[key]), 'Invalid engagement thread identity')
            if name == 'citations':
                require(row.get('kind') in ('request', 'published'), 'Invalid citation kind')
                fields = ('citing_party', 'citing_work', 'cited_item')
                statuses = ('requested', 'link-provided', 'cited-preprint', 'cited-published', 'candidate', 'rejected')
            else:
                require('kind' not in row or row['kind'] == 'collaboration', 'Invalid collaboration kind')
                for key in ('last_inbound_at', 'last_outbound_at'):
                    require(key in row and (row[key] is None or instant(row[key]) is not None),
                            'Invalid collaboration correspondence timestamp')
                fields = ('title', 'our_part', 'their_part', 'authorship', 'shared_location')
                statuses = ('proposed', 'active', 'drafting', 'submitted', 'published', 'paused', 'closed')
            for key in fields:
                require(isinstance(row.get(key), str), 'Missing engagement text field: ' + key)
            require(row.get('status') in statuses, 'Invalid engagement status')
            require(name == 'citations' and row['kind'] == 'published' or bool(contact_ids),
                    'Engagement requires a contact')
            require(nonempty(row['cited_item']) and nonempty(row['citing_party']) if name == 'citations'
                    else nonempty(row['title']), 'Missing engagement subject')
        counts[name] = len(table[name])
    return counts


def urgency(row, today):
    deadline = day(row['deadline'])
    tier = 2 if row['ball'] != 'us' else 0 if deadline is not None and deadline <= today + 7 else 1
    return (tier, int(tier == 1 and row.get('kind') != 'request'),
            deadline if deadline is not None else MISSING, day(row['waiting_since']) or MISSING)


def overdue(row, table, today):
    return row['ball'] == 'us' and (urgency(row, today)[0] == 0 or
        (table == 'collaborations' or row.get('kind') == 'request') and
        today - day(row['waiting_since']) > (2 if table == 'citations' else 3))


def cell(value):
    if value is not None and not isinstance(value, str):
        return '; '.join(cell(v) for v in value)
    text = '' if value is None else value
    return (text.replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')
            .replace('|', '&#124;').replace('\n', '<br>').replace('\r', '<br>'))


def views(tables):
    validate(tables)
    outputs = {}
    for table in TABLES:
        rows = tables.get(table, {}).get(table, [])
        # A checked view is a snapshot of this register's last recorded UTC day.
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        today = max(((instant(row['updated_at']) - epoch).days + 719163 for row in rows), default=719163)
        if table == 'citations':
            title = '4 · 引用与可引用地址'
            headings = '编号 | 类别 | 引用方 | 引用作品 | 我方成果'
            fields = ('id', 'kind', 'citing_party', 'citing_work', 'cited_item')
        else:
            title = '5 · 合作项目'
            headings = '编号 | 题目 | 我方工作 | 对方工作 | 署名约定 | 共享位置 | 最近来信 | 最近发信'
            fields = ('id', 'title', 'our_part', 'their_part', 'authorship', 'shared_location',
                      'last_inbound_at', 'last_outbound_at')
        lines = ['# ' + title, '',
            '提醒与排序截至本表最近更新的 UTC 日期；当前逾期状态见健康输出。署名决定仍由所有者作出。登记不授予发送或发表权限。', '',
            f'| {headings} | 联系人编号 | 状态 | 下一步归属 | 我方等待起日 | 对方截止日 | 截止依据 | 证据 | 下一步 | 更新时间 | 提醒 |',
            '| ' + ' | '.join(['---'] * (len(fields) + 10)) + ' |']
        for row in sorted(rows, key=lambda r: (not overdue(r, table, today), urgency(r, today), r['id'])):
            values = [cell(row[key]) for key in (*fields, 'contact_ids', 'status', 'ball', 'waiting_since',
                      'deadline', 'deadline_evidence', 'evidence', 'next_action', 'updated_at')]
            values.append('逾期／临近截止' if overdue(row, table, today) else '')
            lines.append('| ' + ' | '.join(values) + ' |')
        outputs['tables/' + table.upper() + '.md'] = '\n'.join(lines) + '\n'
    return outputs
