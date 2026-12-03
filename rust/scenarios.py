#!/usr/bin/env python3
"""Run the Rust stages on the same committed Python-first scenarios."""
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def main():
    # Rebuild every scenario/example binary before executing any parity case.
    subprocess.run(['cargo', 'build', '--locked', '--offline', '--workspace', '--all-targets'], cwd=ROOT / 'rust', check=True)
    cases = [json.loads(path.read_text()) for path in sorted((ROOT / 'scenarios/cases').glob('*.json'))]
    assert len(cases) >= 40
    read_cases = [c for c in cases if c['stage'] == 'collection' and c.get('operation') == 'read']
    core_cases = [c for c in cases if c not in read_cases]
    result = subprocess.run([str(ROOT / 'rust/target/debug/examples/scenarios'), '--jsonl'], input=''.join(json.dumps(c, ensure_ascii=False) + '\n' for c in core_cases), text=True, capture_output=True)
    if result.returncode:
        sys.stderr.write(result.stderr)
    assert result.returncode == 0
    counts = json.loads(result.stdout)
    subprocess.run(['cargo','build','--locked','--offline','-p','outreach-cma','--example','collection_reads'],cwd=ROOT/'rust',check=True)
    reads = subprocess.run([str(ROOT/'rust/target/debug/examples/collection_reads')],input=''.join(json.dumps(c)+'\n' for c in read_cases),text=True,capture_output=True)
    if reads.returncode: sys.stderr.write(reads.stderr)
    assert reads.returncode == 0
    observed = json.loads(reads.stdout)
    for key in counts: counts[key] += observed[key]
    assert counts['equal'] == sum(c['stage'] in {'mathesis','publication','sent','pool','delivery','intake','inbound','formalization','prior-work','admission','collection'} for c in cases) and counts['different'] == 0
    presentation = subprocess.run([str(ROOT / 'rust/target/debug/examples/mail_html_scenarios')],
                                  input=(ROOT / 'scenarios/mail-html.json').read_text(), text=True, capture_output=True)
    if presentation.returncode:
        sys.stderr.write(presentation.stderr)
    assert presentation.returncode == 0
    observed = json.loads(presentation.stdout)
    assert observed == {'equal': len(json.loads((ROOT / 'scenarios/mail-html.json').read_text())), 'different': 0, 'skipped': 0}
    counts['equal'] += observed['equal']
    subprocess.run(['cargo', 'test', '--locked', '--offline', '-p', 'outreach-cli', '--test', 'note_chain'],
                   cwd=ROOT / 'rust', check=True)
    # The CLI test obtains declared dispositions and fresh legacy-Python
    # envelope expectations without calling Rust for its oracle. It compares
    # contract fields, so keep its count distinct from complete stage parity.
    counts['note_chain_python_contracts_equal'] = len(json.loads((ROOT / 'scenarios/note-chain.json').read_text())['cases'])
    counts['note_chain_reducer_sequences_passed'] = len(json.loads((ROOT / 'scenarios/note-chain.json').read_text())['reducer_sequences'])
    print(json.dumps(counts, sort_keys=True))


if __name__ == '__main__': main()
