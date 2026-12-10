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
    base = {'contacts': {'contacts': [{'id': 'contact-a', 'name': 'Synthetic A', 'email': 'a@example.invalid'}]},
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
    for updated in ('2026-12-08', '2026-12-10T00:30:00+02:00', '2026-12-10T23:59:59.999999Z',
                    '2026-12-10T12:00:00-09:30', '0001-01-01', '9999-12-31T23:59:59.999999Z'):
        for ball in ('us', 'them', 'none'):
            tables = copy.deepcopy(base)
            tables['citations']['citations'] = [citation(updated_at=updated, ball=ball,
                citing_work='A | B\n<synthetic> & C', deadline='2026-12-18', deadline_evidence='synthetic:deadline')]
            for now in (0, NOW.timestamp(), NOW.timestamp() + 30 * 86400):
                assert engagement_views.views(tables) == engagements.native('views', tables=tables, now=now), \
                    'Synthetic register renderer parity differs'
                renders += 1
    print(f'Engagement parity: {len(cases)} validation cases ({rejected} rejections), '
          f'{renders} snapshot render/time comparisons, all equal')


if __name__ == '__main__':
    run()
