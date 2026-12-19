#!/usr/bin/env python3
"""Stage 5: fresh ORC plans, streamed files, standalone verify, Arrow and full-space evidence.

Does not modify the locked corpus. Each invocation gets its own output directory.
"""
import argparse
import hashlib
import json
from pathlib import Path
import tempfile
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.orc as orc
from check_corpus import PROJECT, classpath, source_hash
from check_convert import run
from check_oracle import CASES, same_values
from check_plan import regression_sources
from forecast_quality import validate, components


def quality_metrics(plan, evidence):
    """Regret requires successful full-input evidence for the entire declared space."""
    if not evidence['sampling']['completeInput']:
        return None, None
    chosen = plan['trials'][plan['selectedTrial']]
    matching = next((t for t in evidence['trials'] if t['configuration'] == chosen['configuration'] and t['status'] == 'ok'), None)
    if matching is None:
        raise RuntimeError('Selected configuration has no successful full-input measurement')
    error = abs(chosen['predictedBytes'] - matching['probeBytes']) / matching['probeBytes']
    regret = None
    if evidence['searchComplete']:
        best = evidence['trials'][evidence['selectedTrial']]['probeBytes']
        regret = (matching['probeBytes'] - best) / best
    if plan['sampling']['completeInput'] and (error != 0 or (regret is not None and regret != 0)):
        raise RuntimeError('Complete-input plan is inconsistent with exhaustive evidence')
    return error, regret


def check(corpus, root, selected_cases):
    if pa.__version__ != '21.0.0':
        raise RuntimeError('Use pinned PyArrow 21.0.0')
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run-', dir=root))
    inputs = output / 'inputs'
    inputs.mkdir()
    java = ['java', '-Xmx768m', '-cp', classpath(), 'org.graphtreeheap.orcleader.cli.Main']
    cases = []
    negatives = []
    for label, relative, columns in CASES:
        table = pq.read_table(corpus / relative, columns=columns).slice(0, 128)
        compatible = [f.name for f in table.schema if not pa.types.is_unsigned_integer(f.type) and f.nullable]
        table = table.select(compatible[:2])
        if not table.num_columns:
            raise RuntimeError(label + ': fixture has no compatible columns')
        source = inputs / (label + '.parquet')
        pq.write_table(table, source, compression='zstd', row_group_size=32)
        cases.append((label, source, None, 256))
    for source in sorted((corpus / 'real/samples').rglob('*small.parquet')):
        label = 'full-' + source.stem
        table = pq.read_table(source)
        compatible = [f.name for f in table.schema if not pa.types.is_unsigned_integer(f.type) and f.nullable]
        if len(compatible) != table.num_columns:
            negatives.append((label, source))
            source = inputs / (label + '-compatible.parquet')
            pq.write_table(table.select(compatible), source, compression='zstd', row_group_size=512)
        cases.append((label, source, None, 256))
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
    # Independent calendar fixture catches differences between hybrid and proleptic readers.
    import datetime
    calendar = inputs / 'calendar.parquet'
    pq.write_table(pa.table({'day': pa.array([datetime.date(1500, 3, 1), datetime.date(1582, 10, 4), datetime.date(1970, 1, 1)], type=pa.date32()),
                            'time': pa.array([-2208988800000000, -1, 1], type=pa.timestamp('us'))}), calendar)
    cases.append(('calendar', calendar, None, 256))
    periodic, small = regression_sources(output)
    cases += [('periodic-metadata', periodic, None, 256), ('small-native-groups', small, None, 256)]
    csv = inputs / 'tokens.csv'
    csv.write_text('id,amount\n01,0.000000001\n1,\n001,large\n')
    schema = inputs / 'csv-schema.json'
    schema.write_text(json.dumps(dict(fields=[dict(name='id', type='STRING', nullable=True), dict(name='amount', type='STRING', nullable=True)])))
    cases.append(('csv-tokens', csv, schema, 256))
    results = []
    for label, source, csv_schema, budget in cases:
        if selected_cases and label not in selected_cases:
            continue
        before = hashlib.sha256(source.read_bytes()).hexdigest()
        plan_path, converted = output / (label + '-plan.json'), output / (label + '.orc')
        extra = ['--csv-schema', str(csv_schema)] if csv_schema else []
        run(java + ['plan', '--format', 'orc', '--input', str(source), '--out', str(plan_path), '--max-candidates', str(budget),
                    '--temp-dir', str(output / 'scratch')] + extra, output / (label + '-plan.log'))
        plan = json.loads(plan_path.read_text())
        receipt = json.loads(run(java + ['convert', '--plan', str(plan_path), '--out', str(converted), '--json'] + extra, output / (label + '-convert.log')))
        verified = json.loads(run(java + ['verify', '--plan', str(plan_path), '--file', str(converted), '--json'] + extra, output / (label + '-verify.log')))
        if receipt != verified or receipt['status'] != 'verified':
            raise RuntimeError(label + ': conversion/standalone verification mismatch')
        expected = pa.table({'id': ['01', '1', '001'], 'amount': ['0.000000001', None, 'large']}) if csv_schema else (
            orc.read_table(source) if source.suffix == '.orc' else pq.read_table(source))
        actual = orc.read_table(converted)
        if not same_values(expected, actual):
            raise RuntimeError(label + ': independent full round-trip mismatch')
        if sum(receipt[k] for k in ('dataBytes', 'indexBytes', 'stripeFooterBytes', 'tailBytes', 'framingBytes')) != receipt['fileBytes']:
            raise RuntimeError(label + ': byte accounting mismatch')
        if receipt['reducedVsBaseline'] != (receipt['fileBytes'] < receipt['baselineBytes']):
            raise RuntimeError(label + ': savings claim mismatch')
        if hashlib.sha256(source.read_bytes()).hexdigest() != before:
            raise RuntimeError(label + ': source changed')
        # ORC -> Parquet: fresh source binding and independent full read, using the same CLI protocol.
        pq_plan, pq_out = output / (label + '-back-plan.json'), output / (label + '-back.parquet')
        run(java + ['plan', '--input', str(converted), '--out', str(pq_plan), '--max-candidates', '0', '--temp-dir', str(output / 'scratch')], output / (label + '-back-plan.log'))
        run(java + ['convert', '--plan', str(pq_plan), '--out', str(pq_out), '--json'], output / (label + '-back-convert.log'))
        if not same_values(expected, pq.read_table(pq_out)):
            raise RuntimeError(label + ': independent ORC -> Parquet round-trip mismatch')
        evidence = plan
        if not plan['sampling']['completeInput'] and budget:
            full = output / (label + '-full-evidence.json')
            run(java + ['plan', '--format', 'orc', '--input', str(source), '--out', str(full),
                        '--sample-rows', str(plan['source']['rows']), '--windows', '1', '--max-sample-bytes', str(128 << 20),
                        '--max-millis', '600000', '--temp-dir', str(output / 'scratch')] + extra, output / (label + '-full-evidence.log'))
            evidence = json.loads(full.read_text())
        probe_error, regret = quality_metrics(plan, evidence)
        validate(receipt['predictionRelativeError'], regret, receipt['predictionScope'])
        chosen = plan['trials'][plan['selectedTrial']]
        component_errors = components(chosen['estimate'], receipt, ['dataBytes', 'indexBytes', 'stripeFooterBytes', 'tailBytes', 'framingBytes'])
        result = dict(complete_sample=plan['sampling']['completeInput'], sampled_rows=plan['sampling']['sampledRows'], case=label, source_sha256=before, rows=receipt['rows'], columns=actual.num_columns,
                      file_bytes=receipt['fileBytes'], baseline_bytes=receipt['baselineBytes'],
                      prediction_scope=receipt['predictionScope'], predicted_bytes=receipt['predictedBytes'], prediction_relative_error=receipt['predictionRelativeError'],
                      probe_prediction_relative_error=probe_error, complete_space_regret=regret,
                      component_errors=component_errors, probe_writes=len(chosen.get('probes', [])),
                      calibration_rows=plan.get('evidence', {}).get('calibrationRows', 0), quality_passed=True,
                      full_space_evidence=evidence['searchComplete'] and evidence['sampling']['completeInput'], search_complete=plan['searchComplete'],
                      independent_full_round_trip=True, standalone_verify=True, cross_format_round_trip=True)
        results.append(result)
        print(f'{label}: {receipt["fileBytes"]} bytes, baseline {receipt["baselineBytes"]}; probe error {probe_error}, regret {regret}; verified', flush=True)
    # Full ClickBench unsigned fields must be refused, rather than silently becoming signed.
    import subprocess
    negative_results = []
    for label, source in negatives:
        if selected_cases and label not in selected_cases:
            continue
        saved, out = output / (label + '-unsupported.json'), output / (label + '-unsupported.orc')
        run(java + ['plan', '--format', 'orc', '--input', str(source), '--out', str(saved), '--max-candidates', '0'], output / (label + '-unsupported-plan.log'))
        attempted = subprocess.run(java + ['convert', '--plan', str(saved), '--out', str(out)], capture_output=True, text=True)
        if not attempted.returncode or out.exists() or 'unsigned' not in attempted.stderr:
            raise RuntimeError(label + ': missing unsigned semantic rejection')
        negative_results.append(dict(case=label, rejection='unsigned', no_output=True))
    report = dict(status='passed', product_source_sha256=source_hash(), pyarrow=pa.__version__, cases=results,
                  semantic_rejections=negative_results, run_directory=str(output),
                  scope='production-file preservation and fixed development gates: size error <=20%, full-space regret <=10%; not held-out release evaluation',
                  validation_script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    (root / 'orc-pipeline-check.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--corpus', type=Path, default=PROJECT.parent / 'orcleader-datasets')
    parser.add_argument('--out', type=Path, default=PROJECT / 'target/stage5')
    parser.add_argument('--case', action='append', default=[])
    args = parser.parse_args()
    check(args.corpus.resolve(), args.out.resolve(), args.case)
