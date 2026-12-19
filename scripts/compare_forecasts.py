#!/usr/bin/env python3
"""Compare production-file prediction errors only for identical input SHA-256 values."""
import argparse
import json
from pathlib import Path
import statistics


def compare(root):
    groups = {}
    for label, after in [('parquet', root / 'parquet/convert-check.json'), ('orc', root / 'orc/orc-pipeline-check.json')]:
        previous = json.loads((root / 'baseline' / (label + '.json')).read_text())
        current = json.loads(after.read_text())
        if current['status'] != 'passed':
            raise RuntimeError(label + ': verification did not pass')
        before = {case['case']: case for case in previous['cases']}
        if set(before) != {case['case'] for case in current['cases']}:
            raise RuntimeError(label + ': case set changed')
        comparisons = []
        for case in current['cases']:
            old = before[case['case']]
            if old['source_sha256'] != case['source_sha256']:
                raise RuntimeError(label + ': source changed: ' + case['case'])
            if not case.get('quality_passed'):
                raise RuntimeError(label + ': missing production-forecast quality check')
            comparisons.append(dict(case=case['case'], source_sha256=case['source_sha256'],
                                    before_error=old['prediction_relative_error'], after_error=case['prediction_relative_error'],
                                    before_file_bytes=old['file_bytes'], after_file_bytes=case['file_bytes'],
                                    predicted_bytes=case['predicted_bytes'], complete_sample=case['complete_sample']))
        groups[label] = dict(before_source=previous['product_source_sha256'], after_source=current['product_source_sha256'],
                             count=len(comparisons), median_before=statistics.median(c['before_error'] for c in comparisons),
                             median_after=statistics.median(c['after_error'] for c in comparisons),
                             max_before=max(c['before_error'] for c in comparisons), max_after=max(c['after_error'] for c in comparisons), cases=comparisons)
    if groups['parquet']['after_source'] != groups['orc']['after_source']:
        raise RuntimeError('Reports describe different source versions')
    report = dict(status='passed', scope='development corpus with identical inputs; complete samples are separated; not held-out evidence', formats=groups)
    (root / 'comparison.json').write_text(json.dumps(report, indent=2) + '\n')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path('target/accuracy'))
    args = parser.parse_args()
    result = compare(args.root)
    for label, group in result['formats'].items():
        print(f'{label}: median {group["median_before"]:.2%} -> {group["median_after"]:.2%}; max {group["max_before"]:.2%} -> {group["max_after"]:.2%}')
