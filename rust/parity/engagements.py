"""Synthetic parity for the Python-only coverage reader and Rust register policy."""
import copy
from pathlib import Path
import sys

ENGINE = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ENGINE))
sys.path.insert(0, str(ENGINE / 'managed/tests'))

from managed import engagement_views, engagements
from managed.queue import GateError
from test_engagements import citation, collaboration, NOW


def run():
    base = {'contacts': {'contacts': [{'id': 'contact-a', 'name': 'Synthetic A', 'email': 'a@example.org'}]},
            'citations': {'schema_version': 1, 'citations': [citation()]},
            'collaborations': {'schema_version': 1, 'collaborations': [collaboration()]}}
    cases = [{}, base, {'citations': {'schema_version': 1, 'citations': []}}]
    for table, make in (('citations', citation), ('collaborations', collaboration)):
        valid = make()
        mutations = [None, [], {}, {**valid, 'id': 'cit-' + 'a' * 81}, {**valid, 'id': 'cit-a\n'}]
        for key in valid:
            for value in (None, [], {}, True, 1, '', 'invalid'):
                mutations.append({**valid, key: value})
            missing = valid.copy(); del missing[key]
            mutations.append(missing)
        for row in mutations:
            tables = copy.deepcopy(base); tables[table][table] = [row]
            cases.append(tables)
        for version in (True, 1.0, '1', 2, None):
            tables = copy.deepcopy(base); tables[table]['schema_version'] = version
            cases.append(tables)
        for value in (None, [], {}, {'schema_version': 1, table: [valid, valid]}):
            tables = copy.deepcopy(base); tables[table] = value
            cases.append(tables)
    rejected = 0
    for tables in cases:
        try:
            expected = engagement_views.validate(tables)
        except GateError:
            expected = None
        try:
            actual = engagements.native('validate', tables=tables, now=0)
        except GateError:
            actual = None
        assert expected == actual, 'Synthetic register validator parity differs'
        rejected += expected is None
    renders = 0
    text = 'A & B | <synthetic>\nnext\rline\r\nend &lt;'
    evidence_vectors = (['<abc@example.org>'], ['<abc@example.org>', '<def@example.org>'],
                        ['<abc@example.org>', '<def@example.org>', text])
    for updated in ('2026-12-08', '2026-12-10T00:30:00+02:00', '2026-12-10T23:59:59.999999Z',
                    '2026-12-10T12:00:00-09:30', '0001-01-01', '9999-12-31T23:59:59.999999Z'):
        for ball in ('us', 'them', 'none'):
            for evidence in evidence_vectors:
                tables = copy.deepcopy(base)
                for table, make, field in (('citations', citation, 'citing_work'),
                                           ('collaborations', collaboration, 'title')):
                    tables[table][table] = [make(updated_at=updated, ball=ball, evidence=evidence,
                        deadline='2026-12-18', deadline_evidence='synthetic:deadline', **{field: text})]
                for now in (0, NOW.timestamp(), NOW.timestamp() + 30 * 86400):
                    expected = engagement_views.views(tables)
                    actual = engagements.native('views', tables=tables, now=now)
                    assert {path: value.encode('utf-8') for path, value in expected.items()} == \
                        {path: value.encode('utf-8') for path, value in actual.items()}, \
                        'Synthetic register renderer byte parity differs'
                    renders += 1
    healths = 0
    for now in (NOW.timestamp(), NOW.timestamp() + 86400, NOW.timestamp() + 30 * 86400):
        today = int(now // 86400) + 719163
        for ball in ('us', 'them', 'none'):
            for deadline in (None, '2026-12-09', '2026-12-17', '2026-12-18'):
                for waiting in ('2026-12-06', '2026-12-08'):
                    tables = copy.deepcopy(base)
                    for table, make in (('citations', citation), ('collaborations', collaboration)):
                        tables[table][table] = [make(ball=ball, deadline=deadline,
                            waiting_since=waiting, deadline_evidence='synthetic:deadline' if deadline else None)]
                    expected = {'counts': {table: sum(engagement_views.overdue(row, table, today)
                        for row in tables[table][table]) for table in engagements.TABLES},
                        'deadline_within_7_days': sum(engagement_views.urgency(row, today)[0] == 0
                            for table in engagements.TABLES for row in tables[table][table])}
                    actual = engagements.native('health', tables=tables, now=now)
                    assert actual == expected, 'Synthetic register aggregate health parity differs'
                    # Identifiers must not affect public output, even as hashes.
                    for table, prefix in (('citations', 'cit-'), ('collaborations', 'collab-')):
                        tables[table][table][0]['id'] = prefix + 'another-private-topic'
                    assert engagements.native('health', tables=tables, now=now) == actual, \
                        'Synthetic register health reveals row identity'
                    healths += 2
    print(f'Engagement parity: {len(cases)} validation cases ({rejected} rejections), '
          f'{renders} snapshot render/time comparisons, {healths} aggregate health comparisons, all equal')


if __name__ == '__main__':
    run()
