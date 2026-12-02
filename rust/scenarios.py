#!/usr/bin/env python3
"""Run the Rust stages on the same committed Python-first scenarios."""
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def main():
    subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'outreach-core', '--example', 'scenarios'], cwd=ROOT / 'rust', check=True)
    cases = [json.loads(path.read_text()) for path in sorted((ROOT / 'scenarios/cases').glob('*.json'))]
    assert len(cases) >= 40
    result = subprocess.run([str(ROOT / 'rust/target/debug/examples/scenarios'), '--jsonl'], input=''.join(json.dumps(c, ensure_ascii=False) + '\n' for c in cases), text=True, capture_output=True)
    if result.returncode:
        sys.stderr.write(result.stderr)
    assert result.returncode == 0
    counts = json.loads(result.stdout)
    assert counts['equal'] == sum(c['stage'] in {'mathesis','publication','sent','pool','delivery','intake','inbound','formalization','prior-work','admission'} for c in cases) and counts['different'] == 0
    subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'outreach-mail', '--example', 'mail_html_scenarios'], cwd=ROOT / 'rust', check=True)
    presentation = subprocess.run([str(ROOT / 'rust/target/debug/examples/mail_html_scenarios')],
                                  input=(ROOT / 'scenarios/mail-html.json').read_text(), text=True, capture_output=True)
    if presentation.returncode:
        sys.stderr.write(presentation.stderr)
    assert presentation.returncode == 0
    observed = json.loads(presentation.stdout)
    assert observed == {'equal': len(json.loads((ROOT / 'scenarios/mail-html.json').read_text())), 'different': 0, 'skipped': 0}
    counts['equal'] += observed['equal']
    print(json.dumps(counts, sort_keys=True))


if __name__ == '__main__': main()
