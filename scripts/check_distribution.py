#!/usr/bin/env python3
"""Validate the relocated CLI artifacts, reports and independently decoded CSV values."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile
from build_artifacts import capture, digest, unchanged
from check_docs import check as check_docs

ROOT = Path(__file__).resolve().parents[1]


def read_plan(path, fmt, source):
    plan = json.loads(path.read_text())
    if (not isinstance(plan, dict) or plan.get('schemaVersion') != 1 or plan.get('format', 'parquet') != fmt
            or plan.get('source', {}).get('rows') != 3 or plan.get('source', {}).get('sha256') != digest(source)
            or [(f.get('name'), f.get('type', {}).get('kind')) for f in plan.get('schema', [])] != [('id', 'STRING'), ('amount', 'STRING')]):
        raise RuntimeError('Unexpected packaged CLI plan')
    return plan


def read_report(text, output, source):
    report = json.loads(text)
    if (not isinstance(report, dict) or report.get('status') != 'verified' or report.get('rows') != 3
            or not output.is_file() or output.stat().st_size == 0 or report.get('fileBytes') != output.stat().st_size
            or report.get('sourceSha256') != digest(source) or report.get('outputSha256') != digest(output)):
        raise RuntimeError('Unexpected packaged CLI verification report')
    return report


def check(root=ROOT):
    archive = root / 'target/orcleader-1.0-SNAPSHOT.zip'
    results = []
    report = dict(status='failed', commands=results)
    log_path = root / 'target/distribution-check.log'
    try:
        with tempfile.TemporaryDirectory(prefix='orcleader package ') as name, log_path.open('w') as log:
            folder = Path(name)
            with zipfile.ZipFile(archive) as packed:
                packed.extractall(folder)
            documentation_issues = check_docs(folder / 'orcleader')
            if documentation_issues:
                raise RuntimeError('Packaged documentation links failed: ' + '; '.join(documentation_issues))
            build = capture(folder / 'orcleader')
            java = ['java', '-Xmx768m', '-jar', str(build.jar)]

            def run(command, action):
                result = subprocess.run(command, cwd=folder, capture_output=True, text=True, timeout=120)
                log.write(result.stdout + result.stderr)
                results.append(dict(action=action, exit_code=result.returncode))
                if result.returncode:
                    raise RuntimeError('Relocated CLI failed; see ' + str(log_path))
                return result.stdout

            for command in (java + ['--help'], [sys.executable, str(folder / 'orcleader/bin/orcleader'), '--help']):
                help_text = run(command, 'help')
                if 'orcleader' not in help_text or any(word not in help_text for word in ('Usage:', 'plan', 'convert', 'verify')):
                    raise RuntimeError('Packaged CLI help does not identify the application')
            source, schema = folder / 'tokens.csv', folder / 'schema.json'
            source.write_text('id,amount\n001,23\n01,\n1,0.001\n')
            schema.write_text(json.dumps(dict(fields=[dict(name=n, type='STRING', nullable=True) for n in ('id', 'amount')])))
            import pyarrow as pa
            import pyarrow.parquet as pq
            import pyarrow.orc as orc
            from check_oracle import same_values
            expected = pa.table({'id': ['001', '01', '1'], 'amount': ['23', None, '0.001']})
            for fmt in ('parquet', 'orc'):
                saved, out = folder / (fmt + '-plan.json'), folder / ('result.' + fmt)
                run(java + ['plan', '--format', fmt, '--input', str(source), '--csv-schema', str(schema), '--out', str(saved), '--max-candidates', '0'], 'plan')
                read_plan(saved, fmt, source)
                converted = read_report(run(java + ['convert', '--plan', str(saved), '--csv-schema', str(schema), '--out', str(out), '--json'], 'convert'), out, source)
                verified = read_report(run(java + ['verify', '--plan', str(saved), '--csv-schema', str(schema), '--file', str(out), '--json'], 'verify'), out, source)
                if converted != verified:
                    raise RuntimeError('Packaged convert/verify reports differ')
                actual = pq.read_table(out) if fmt == 'parquet' else orc.read_table(out)
                if not expected.schema.equals(actual.schema, check_metadata=False) or not same_values(expected, actual):
                    raise RuntimeError('Packaged application changed CSV values/nulls')
            unchanged(build)
            report.update(status='passed', build_artifacts=build.fingerprint, independent_full_round_trip=True,
                          archive_bytes=archive.stat().st_size, fixture='CSV leading zeros, null token, explicit STRING schema; extracted path contains spaces')
    except Exception as error:
        report['reason'] = str(error)
        raise
    finally:
        (root / 'target/distribution-check.json').write_text(json.dumps(report, indent=2) + '\n')
    print('Extracted distribution: 8/8 commands and independent round-trips passed')
    return report


if __name__ == '__main__':
    check()
