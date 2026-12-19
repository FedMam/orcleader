#!/usr/bin/env python3
"""Smoke-test the extracted distribution without Maven/Surefire or the checkout classpath."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def check():
    archive = ROOT / 'target/orcleader-1.0-SNAPSHOT.zip'
    results = []
    log_path = ROOT / 'target/distribution-check.log'
    with tempfile.TemporaryDirectory(prefix='orcleader package ') as name, log_path.open('w') as log:
        folder = Path(name)
        with zipfile.ZipFile(archive) as packed:
            packed.extractall(folder)
        app = folder / 'orcleader'
        jar = app / 'orcleader-1.0-SNAPSHOT.jar'
        java = ['java', '-Xmx768m', '-jar', str(jar)]
        commands = [java + ['--help'], [sys.executable, str(app / 'bin/orcleader'), '--help']]
        source, schema = folder / 'tokens.csv', folder / 'schema.json'
        source.write_text('id,amount\n001,23\n01,\n1,0.001\n')
        schema.write_text(json.dumps(dict(fields=[dict(name=n, type='STRING', nullable=True) for n in ('id', 'amount')])))
        for fmt in ('parquet', 'orc'):
            saved, out = folder / (fmt + '-plan.json'), folder / ('result.' + fmt)
            commands += [java + ['plan', '--format', fmt, '--input', str(source), '--csv-schema', str(schema), '--out', str(saved), '--max-candidates', '0'],
                         java + ['convert', '--plan', str(saved), '--csv-schema', str(schema), '--out', str(out), '--json'],
                         java + ['verify', '--plan', str(saved), '--csv-schema', str(schema), '--file', str(out), '--json']]
        for command in commands:
            result = subprocess.run(command, cwd=folder, stdout=log, stderr=subprocess.STDOUT, timeout=120)
            results.append(dict(action=command[command.index('--help')] if '--help' in command else next(v for v in ('plan', 'convert', 'verify') if v in command), exit_code=result.returncode))
            if result.returncode:
                raise RuntimeError('Relocated CLI failed; see ' + str(log_path))
    report = dict(status='passed', commands=results, archive_bytes=archive.stat().st_size, fixture='CSV leading zeros, null token, explicit STRING schema; extracted path contains spaces')
    (ROOT / 'target/distribution-check.json').write_text(json.dumps(report, indent=2) + '\n')
    print('Extracted distribution: 8/8 commands passed')


if __name__ == '__main__':
    check()
