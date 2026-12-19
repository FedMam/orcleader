#!/usr/bin/env python3
"""Reproduce stage 4: fresh plan -> streamed conversion -> standalone full verify -> independent Arrow read.

Uses the pinned PyArrow 21.0.0 corpus environment. Generated files stay in target/stage4.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.orc as orc
from check_corpus import PROJECT, classpath, source_hash
from check_oracle import CASES, same_values
from check_plan import regression_sources
from forecast_quality import validate, components


def run(command, log):
    result = subprocess.run(command, capture_output=True, text=True)
    log.write_text(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError(f'Command failed ({result.returncode}): see {log}')
    return result.stdout


def check(corpus, output):
    if pa.__version__ != '21.0.0':
        raise RuntimeError('Use the pinned corpus environment: PyArrow 21.0.0')
    output.mkdir(parents=True, exist_ok=True)
    report_root = output
    output = Path(tempfile.mkdtemp(prefix='run-', dir=output))
    inputs = output / 'inputs'
    inputs.mkdir(exist_ok=True)
    java = ['java', '-Xmx768m', '-cp', classpath(), 'org.graphtreeheap.orcleader.cli.Main']
    cases = []
    for label, relative, columns in CASES:
        table = pq.read_table(corpus / relative, columns=columns).slice(0, 128)
        table = table.select(table.column_names[:2])
        source = inputs / (label + '.parquet')
        pq.write_table(table, source, compression='zstd', row_group_size=32)
        cases.append((label, source, None, 256))
    for source in sorted((corpus / 'real/samples').rglob('*small.parquet')):
        cases.append(('full-' + source.stem, source, None, 256))
    for label, relative, budget in [
        ('monotonic', 'synthetic/regression/monotonic.parquet', 256),
        ('dictionary-cliff', 'synthetic/holdout/dictionary_cliff.parquet', 256),
        ('heterogeneous', 'synthetic/holdout/heterogeneous_rare.parquet', 256),
        ('wide-1000', 'synthetic/regression/wide_1000.parquet', 0),
        ('orc-timestamps', 'synthetic/regression/timestamps_supported.orc', 256),
        ('orc-floats', 'synthetic/regression/float_specials.orc', 256),
        ('orc-decimal', 'synthetic/regression/decimal_limits.orc', 256),
        ('orc-dictionary', 'synthetic/holdout/dictionary_cliff.orc', 256),
        ('all-nulls', 'synthetic/regression/all_nulls.parquet', 256),
    ]:
        cases.append((label, corpus / relative, None, budget))
    periodic, small = regression_sources(output)
    cases += [('periodic-metadata', periodic, None, 256), ('small-native-groups', small, None, 256)]
    csv = inputs / 'tokens.csv'
    csv.write_text('id,amount\n01,0.000000001\n1,\n001,large\n')
    schema = inputs / 'csv-schema.json'
    schema.write_text(json.dumps(dict(fields=[dict(name='id', type='STRING', nullable=False), dict(name='amount', type='STRING', nullable=True)])))
    cases.append(('csv-tokens', csv, schema, 256))
    results = []
    for label, source, csv_schema, budget in cases:
        before = hashlib.sha256(source.read_bytes()).hexdigest()
        plan, converted = output / (label + '-plan.json'), output / (label + '.parquet')
        extra = ['--csv-schema', str(csv_schema)] if csv_schema else []
        run(java + ['plan', '--input', str(source), '--out', str(plan), '--max-candidates', str(budget),
                    '--temp-dir', str(output / 'scratch')] + extra, output / (label + '-plan.log'))
        receipt = json.loads(run(java + ['convert', '--plan', str(plan), '--out', str(converted), '--json'] + extra,
                                 output / (label + '-convert.log')))
        verified = json.loads(run(java + ['verify', '--plan', str(plan), '--file', str(converted), '--json'] + extra,
                                  output / (label + '-verify.log')))
        if receipt != verified or receipt['status'] != 'verified':
            raise RuntimeError(label + ': conversion and standalone verification disagree')
        if csv_schema:
            expected = pa.table({'id': ['01', '1', '001'], 'amount': ['0.000000001', None, 'large']})
        else:
            expected = orc.read_table(source) if source.suffix == '.orc' else pq.read_table(source)
        actual = pq.read_table(converted)
        if not same_values(expected, actual):
            raise RuntimeError(label + ': independent reader found changed values')
        if source.suffix == '.parquet' and not expected.schema.equals(actual.schema, check_metadata=False):
            raise RuntimeError(label + ': Arrow logical schema/nullability mismatch')
        if hashlib.sha256(source.read_bytes()).hexdigest() != before:
            raise RuntimeError(label + ': source changed')
        if receipt['reducedVsBaseline'] != (receipt['fileBytes'] < receipt['baselineBytes']):
            raise RuntimeError(label + ': incorrect savings claim')
        if sum(receipt[k] for k in ('dataBytes', 'indexBytes', 'footerBytes', 'framingBytes')) != receipt['fileBytes']:
            raise RuntimeError(label + ': incorrect byte accounting')
        saved_plan = json.loads(plan.read_text())
        forecast = saved_plan['outputForecast']
        validate(receipt['predictionRelativeError'], None, receipt['predictionScope'])
        component_errors = components(forecast, receipt, ['dataBytes', 'indexBytes', 'footerBytes', 'framingBytes'])
        results.append(dict(complete_sample=saved_plan['sampling']['completeInput'], sampled_rows=saved_plan['sampling']['sampledRows'], case=label, source_sha256=before, rows=receipt['rows'], columns=len(actual.schema),
                            file_bytes=receipt['fileBytes'], baseline_bytes=receipt['baselineBytes'], predicted_bytes=receipt['predictedBytes'], prediction_scope=receipt['predictionScope'],
                            component_errors=component_errors, quality_passed=True, reduced_vs_baseline=receipt['reducedVsBaseline'], prediction_relative_error=receipt['predictionRelativeError'],
                            independent_full_round_trip=True, standalone_verify=True))
        print(f'{label}: {receipt["rows"]} rows, {receipt["fileBytes"]} bytes, baseline {receipt["baselineBytes"]}, verified', flush=True)
    report = dict(status='passed', product_source_sha256=source_hash(), pyarrow=pa.__version__, cases=results,
                  scope='full decoded values and schema; forecast error reported separately', run_directory=str(output),
                  validation_script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    (report_root / 'convert-check.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--corpus', type=Path, default=PROJECT.parent / 'orcleader-datasets')
    parser.add_argument('--out', type=Path, default=PROJECT / 'target/stage4')
    args = parser.parse_args()
    check(args.corpus.resolve(), args.out.resolve())
