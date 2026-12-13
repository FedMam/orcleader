#!/usr/bin/env python3
"""Check stage-3 forecasts against fresh stage-1 oracles and independent full writes.

Run check_oracle.py first in the pinned PyArrow 21.0.0 corpus environment.
Outputs are disposable, under target/stage3 by default.
"""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq
from check_corpus import PROJECT, classpath, source_hash
from check_oracle import CASES, same_values

DRIVER = r'''
import java.nio.file.*;
import java.util.*;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.bench.*;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
public class CheckPlanWrite {
  public static void main(String[] args) throws Exception {
    var plan = PlanIO.read(Path.of(args[0]));
    var selected = plan.selected();
    var source = OracleInput.read(Path.of(plan.source().path()), plan.source().csvOptions(), 150000, 134217728);
    var finalists = new ArrayList<Map<String, Object>>();
    for (var layout : plan.layouts()) if (layout.status().equals("ok")) {
      var out = layout.id().equals(plan.selectedLayoutId()) ? Path.of(args[1])
          : Path.of(args[1] + "." + layout.id() + ".parquet");
      var choices = layout.columns().stream().map(ParquetPlan.ColumnPlan::selected).toList();
      TableFileWriter.parquet(out, source, choices, layout.layout().writerLayout());
      var decoded = OracleInput.read(out, null, 150000, 134217728);
      if (!source.columns().equals(decoded.columns())) throw new IllegalStateException("finalist changed values");
      finalists.add(Map.of("layout", layout.id(), "bytes", Files.size(out), "path", out.toString(),
          "predicted", layout.predicted().totalBytes()));
    }
    var baseline = Collections.nCopies(selected.columns().size(), new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1));
    var out = Path.of(args[2]);
    TableFileWriter.parquet(out, source, baseline, selected.layout().writerLayout());
    if (!source.columns().equals(OracleInput.read(out, null, 150000, 134217728).columns())) throw new IllegalStateException("baseline changed values");
    Files.writeString(Path.of(args[3]), org.graphtreeheap.orcleader.report.Json.pretty(finalists));
  }
}
'''


def run(command, log):
    result = subprocess.run(command, capture_output=True, text=True)
    log.write_text(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError(f'Command failed ({result.returncode}): see {log}')


def validate_quality(error, error_limit, comparison, require_oracle, finalist_regret, finalist_limit, unreliable):
    if error > error_limit:
        raise RuntimeError(f'Forecast error {error:.2%} exceeds fixed case limit {error_limit:.2%}')
    if error > 0.20 and not unreliable:
        raise RuntimeError('Large forecast error has no reliability warning')
    if finalist_regret > finalist_limit:
        raise RuntimeError(f'Selection regret against measured finalists {finalist_regret:.2%} exceeds {finalist_limit:.2%}')
    if require_oracle:
        regret = comparison.get('regret')
        if comparison.get('status') != 'complete-oracle' or regret is None or not 0 <= regret <= 0.01:
            raise RuntimeError('Full-oracle regret must be present and at most 1%')


def regression_sources(output):
    folder = output / 'inputs'
    folder.mkdir(exist_ok=True)
    periodic = folder / 'periodic-metadata.parquet'
    strings = [None, 'a' * 512, 'b' * 512, 'c' * 512]
    table = pa.table({'value': pa.array([strings[i // 1024 % 4] for i in range(128000)], type=pa.string())})
    pq.write_table(table, periodic, compression='zstd', row_group_size=32768)
    small = folder / 'small-native-groups.parquet'
    pq.write_table(pa.table({'id': pa.array(range(8192), type=pa.int32())}), small, compression='zstd', row_group_size=512)
    return periodic, small


def check(corpus, oracles, output):
    if pa.__version__ != '21.0.0':
        raise RuntimeError('Use pinned PyArrow 21.0.0')
    output.mkdir(parents=True, exist_ok=True)
    cp = classpath()
    java = ['java', '-Xmx768m', '-cp', cp, 'org.graphtreeheap.orcleader.cli.Main']
    results = []
    periodic, small = regression_sources(output)
    cases = [(label, oracles / (label + '.parquet'), oracles / (label + '-0.json'), 256, 0.01, 0.01) for label, _, _ in CASES]
    cases += [
        ('monotonic', corpus / 'synthetic/regression/monotonic.parquet', None, 256, 0.02, 0.05),
        ('dictionary-cliff', corpus / 'synthetic/holdout/dictionary_cliff.parquet', None, 256, 0.02, 0.05),
        ('heterogeneous', corpus / 'synthetic/holdout/heterogeneous_rare.parquet', None, 256, 0.30, 0.10),
        ('wide-1000', corpus / 'synthetic/regression/wide_1000.parquet', None, 0, 0.01, 0.01),
        ('orc-timestamps', corpus / 'synthetic/regression/timestamps_supported.orc', None, 256, 0.02, 0.05),
        ('orc-floats', corpus / 'synthetic/regression/float_specials.orc', None, 256, 0.02, 0.05),
        ('orc-decimal', corpus / 'synthetic/regression/decimal_limits.orc', None, 256, 0.02, 0.05),
        ('periodic-metadata', periodic, None, 256, 0.03, 0.03),
        ('small-native-groups', small, None, 256, 0.02, 0.02),
    ]
    with tempfile.TemporaryDirectory(prefix='orcleader-plan-check-') as name:
        temp = Path(name)
        driver = temp / 'CheckPlanWrite.java'
        driver.write_text(DRIVER)
        subprocess.run(['javac', '--release', '17', '-cp', cp, '-d', str(temp), str(driver)], check=True)
        for label, source, oracle, budget, error_limit, finalist_limit in cases:
            saved = output / (label + '-plan.json')
            args = ['plan', '--input', str(source), '--out', str(saved), '--temp-dir', str(output / 'scratch'),
                    '--max-candidates', str(budget)]
            if oracle:
                args += ['--oracle', str(oracle)]
            run(java + args, output / (label + '-plan.log'))
            run(java + ['explain', '--plan', str(saved)], output / (label + '-explain.log'))
            plan = json.loads(saved.read_text())
            selected = next(l for l in plan['layouts'] if l['id'] == plan['selectedLayoutId'])
            actual_file, baseline_file = output / (label + '-selected.parquet'), output / (label + '-baseline.parquet')
            run(['java', '-Xmx768m', '-cp', str(temp) + ':' + cp, 'CheckPlanWrite',
                 str(saved), str(actual_file), str(baseline_file), str(output / (label + '-finalists.json'))], output / (label + '-write.log'))
            source_table = orc.read_table(source) if source.suffix == '.orc' else pq.read_table(source)
            if not same_values(source_table, pq.read_table(actual_file)) or not same_values(source_table, pq.read_table(baseline_file)):
                raise RuntimeError(label + ': independent reader found changed values')
            finalists = json.loads((output / (label + '-finalists.json')).read_text())
            for finalist in finalists:
                if not same_values(source_table, pq.read_table(finalist['path'])):
                    raise RuntimeError(label + ': independent reader found changed finalist values')
            best_finalist = min(f['bytes'] for f in finalists)
            predicted, actual = selected['predicted']['totalBytes'], actual_file.stat().st_size
            error = abs(predicted - actual) / actual
            comparison = plan['oracleComparison']
            if oracle and (comparison['status'] != 'complete-oracle' or comparison['selectedActualBytes'] != actual):
                raise RuntimeError(label + ': invalid oracle comparison')
            unreliable = any(w.startswith(('heterogeneous-row-group-sizes:', 'validation-size-error-above-20-percent'))
                             for w in selected['warnings'])
            finalist_regret = (actual - best_finalist) / best_finalist
            validate_quality(error, error_limit, comparison, oracle is not None, finalist_regret, finalist_limit, unreliable)
            if label == 'periodic-metadata' and any(abs(f['predicted'] - f['bytes']) / f['bytes'] > error_limit for f in finalists):
                raise RuntimeError('Periodic metadata: inaccurate forecast of a rejected finalist')
            if plan['search']['fullConfigurationSearchComplete'] or not selected['validation']['verified']:
                raise RuntimeError(label + ': invalid search/validation claims')
            results.append(dict(case=label, source_sha256=plan['source']['sha256'], rows=plan['source']['rows'],
                                columns=len(plan['schema']), sampled_rows=plan['sampling']['sampledRows'],
                                predicted_bytes=predicted, actual_bytes=actual, baseline_bytes=baseline_file.stat().st_size,
                                prediction_relative_error=error, oracle=comparison,
                                quality_limits=dict(max_relative_error=error_limit, max_oracle_regret=0.01 if oracle else None,
                                                    max_finalist_regret=finalist_limit),
                                best_finalist_bytes=best_finalist, finalist_regret=finalist_regret, quality_passed=True,
                                within_reference_tolerance=error <= 0.20, unreliable_forecast_marked=unreliable,
                                column_search_complete=plan['search']['columnSearchComplete'],
                                independent_full_round_trip=True))
            print(f'{label}: forecast {predicted}, actual {actual}, error {error:.2%}, regret {comparison["regret"]}', flush=True)
    report = dict(status='passed', product_source_sha256=source_hash(), pyarrow=pa.__version__,
                  reference_relative_error_tolerance=0.20,
                  acceptance='independent full round-trip and fixed per-case error, oracle-regret and finalist-regret limits; warnings do not waive limits',
                  cases=results)
    (output / 'plan-check.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--corpus', type=Path, default=PROJECT.parent / 'orcleader-datasets')
    parser.add_argument('--oracles', type=Path, default=PROJECT / 'target/stages-1-2/oracle')
    parser.add_argument('--out', type=Path, default=PROJECT / 'target/stage3')
    args = parser.parse_args()
    check(args.corpus.resolve(), args.oracles.resolve(), args.out.resolve())
