#!/usr/bin/env python3
"""Manual offline differential tool for synthetic quote parity and acceptance.

Not wired into rust.yml. The default baseline is pre-change main at e7eff26.
"""
import argparse
import json
from pathlib import Path
import random
import re
import subprocess
import sys
import types

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from managed import mail_html
from scenarios.mail_html import ordered_list_fixtures


def lines(text):
    return mail_html._quoted_lines(mail_html.normalize_html_text(text).split('\n'))


def only_numbers_added(candidate, previous):
    actual, old = lines(candidate), lines(previous)
    return (len(actual) == len(old) and actual != old
            and all(a == b or re.fullmatch(r'[0-9]+\. ' + re.escape(b), a)
                    for a, b in zip(actual, old)))


def fragments(seed, count):
    fixtures = ordered_list_fixtures()
    yield from (fragment for _, fragment, _ in fixtures)
    rng = random.Random(seed)
    header = fixtures[0][1].split('<ol', 1)[0]
    attrs = ['', ' start="1"', ' start="3"', ' start="0"', ' type="1" start="9"',
             ' start="99999999999999999999"', ' start="&#51;"', ' start=" +003 "',
             ' type="a"', ' reversed', ' start="-1"', ' start="oops"',
             ' start="1.5"', ' start', ' start="1" start="2"',
             ' start="999999999"', ' start="1000000000"', ' start=3\u00a0',
             ' type=1\u00a0', ' reversed\u00a0', ' type="&#49;" start="&#51;"']

    def tree(depth):
        tag = rng.choice(['ul', 'ol', 'ol'])
        opening = '<' + tag + (rng.choice(attrs) if tag == 'ol' else '') + '>'
        items = []
        for i in range(rng.randint(1, 4)):
            label = f'Bed {depth} seed {i} λ'
            label = rng.choice([label, '<strong>' + label + '</strong>',
                                '<p><strong>' + label + '</strong> grows.</p>',
                                '<br>&nbsp;<span>' + label + '</span>',
                                '<a href="https://example.invalid/bed">' + label + '</a>',
                                '<a href="https://example.invalid/seed"></a>'
                                '<a href="https://example.invalid/iris">https://example.invalid/iris</a>'])
            if depth and rng.random() < .45:
                label += tree(depth - 1)
            value = rng.choice([' value="7"', ' type="a"', ' type="1"', ' type',
                                ' value\u00a0', ' data=x\u00a0type']) if rng.random() < .2 else ''
            items.append('<li' + value + '>' + label + '</li>')
        return opening + ''.join(items) + '</' + tag + '>'

    for _ in range(count):
        fragment = header + tree(2)
        if rng.random() < .25:
            fragment = fragment.replace('<ol', '<OL').replace('</ol', '</OL').replace('start=', 'START=')
        if rng.random() < .2:
            fragment = fragment.replace('<li>', '<li/>Empty<li>')
        if rng.random() < .2:
            fragment = fragment.replace('<li>', '<li><ol/><head>hidden</head>')
        yield fragment


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', default='e7eff26')
    parser.add_argument('--seed', type=int, default=1231)
    parser.add_argument('--iterations', type=int, default=1000)
    args = parser.parse_args()
    baseline = types.ModuleType('managed._baseline_mail_html')
    source = subprocess.check_output(['git', 'show', args.baseline + ':managed/mail_html.py'], cwd=ROOT, text=True)
    exec(compile(source, '<local baseline mail_html>', 'exec'), baseline.__dict__)
    revision = subprocess.check_output(['git', 'rev-parse', args.baseline], cwd=ROOT, text=True).strip()
    subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'outreach-mail',
                    '--example', 'mail_html_scenarios'], cwd=ROOT / 'rust', check=True)
    cases = []
    accepted_before = new_acceptances = comparisons = additions = 0
    for i, fragment in enumerate(fragments(args.seed, args.iterations)):
        source = {'subject': 'Garden notes', 'body': {'contentType': 'html', 'content': fragment}}
        plain = 'A different plain alternative.'
        old = baseline.quote_suffixes(source, plain)
        new = mail_html.quote_suffixes(source, plain)
        # Stronger than an acceptance sample: every old candidate is byte-identical
        # in its original position. The comparison algorithm itself is unchanged.
        assert new[:len(old)] == old, f'candidate regression at {i}'
        for extra in new[len(old):]:
            assert any(only_numbers_added(extra, previous) for previous in old[1:]), i
            additions += 1
        cases.append({'id': f'fuzz-{i}-candidates', 'op': 'quote-suffixes',
                      'input': {'source': source, 'source_text': plain}, 'expected': list(new)})
        observations = list(dict.fromkeys(old + new))
        # Keep a second target when removing one, so the observed quote still
        # requires HTML verification even if its plain source agrees exactly.
        for extra in new[len(old):]:
            observations += [re.sub(r'(?m)^([0-9]+)\. ', lambda m: str(int(m[1]) + 1) + '. ', extra, count=1),
                             extra.replace('<mailto:cora@example.invalid>', '')]
        for j, observed in enumerate(observations):
            body = observed.split('Subject: Garden notes', 1)[1].lstrip('\n')
            # Also test the production condition: plain source equals the readback.
            for same_plain in (False, True):
                text = 'Reviewed.\n' + mail_html.normalize_html_text(observed)
                input_plain = body if same_plain else plain
                before = baseline.quote_suffixes(source, input_plain)
                after = mail_html.quote_suffixes(source, input_plain)
                old_match = baseline.letter_matches(text, 'Reviewed.', html_letter=True, quote_suffixes=before)
                match = mail_html.letter_matches(text, 'Reviewed.', html_letter=True, quote_suffixes=after)
                assert not old_match or match, f'acceptance regression at {i}/{j}'
                accepted_before += old_match
                if match and not old_match:
                    assert any(lines(observed) == lines(extra) for extra in after[len(before):]), i
                    new_acceptances += 1
                cases.append({'id': f'fuzz-{i}-{j}-{same_plain}', 'op': 'quote-match',
                              'input': {'source': source, 'source_text': input_plain,
                                        'text': text, 'expected': 'Reviewed.'}, 'expected': match})
                comparisons += 1
    # The Rust example asserts full strings and vector order as well as booleans.
    result = subprocess.run([str(ROOT / 'rust/target/debug/examples/mail_html_scenarios')],
                            input=json.dumps(cases), text=True, capture_output=True)
    if result.returncode:
        sys.stderr.write(result.stderr)
        result.check_returncode()
    counts = json.loads(result.stdout)
    assert counts == {'equal': len(cases), 'different': 0, 'skipped': 0}, counts
    print(json.dumps({'seed': args.seed, 'baseline': revision, 'fragments': i + 1,
                      'rust_python_equal': len(cases), 'acceptance_comparisons': comparisons,
                      'previous_acceptances_preserved': accepted_before,
                      'candidate_additions_only_ordered_markers': additions,
                      'new_acceptances_only_ordered_markers': new_acceptances,
                      'regressions': 0}, sort_keys=True))


if __name__ == '__main__':
    main()
