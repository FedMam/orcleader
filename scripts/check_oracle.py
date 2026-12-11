#!/usr/bin/env python3
"""Reproduce whole-file oracles on six small, fully specified corpus derivatives.
Requires the pinned PyArrow environment in ../orcleader-datasets/requirements.txt.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import tempfile
import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq
from check_corpus import PROJECT, classpath, source_hash

CASES = [
    ('clickbench', 'real/samples/clickbench/clickbench-part-0-small.parquet', ['WatchID', 'CounterID']),
    ('nyc-taxi', 'real/samples/nyc-taxi/nyc-yellow-2024-01-small.parquet', ['VendorID', 'trip_distance']),
    ('bank', 'real/samples/uci-bank-marketing/bank-development-small.parquet', ['age', 'job']),
    ('timestamps', 'synthetic/regression/timestamps_supported.parquet', None),
    ('floats', 'synthetic/regression/float_specials.parquet', None),
    ('decimal', 'synthetic/regression/decimal_limits.parquet', None),
]
DRIVER = r'''
import java.nio.file.*;
import java.util.*;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.corpus.*;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
public class IndependentWrite {
  public static void main(String[] args) throws Exception {
    var table = CorpusIO.readComplete(Path.of(args[0]), null, 4096, 67108864);
    var choices = table.columns().stream().map(c -> new ParquetCandidate(Encoding.PLAIN,
        CompressionCodecName.SNAPPY, -1)).toList();
    TableFileWriter.parquet(Path.of(args[1]), table, choices, WriteLayout.defaults().get(0));
    TableFileWriter.orc(Path.of(args[2]), table, OrcColumnWriter.defaultCandidate(), WriteLayout.defaults().get(0));
  }
}
'''


def same_values(expected, actual):
    actual = actual.cast(expected.schema)
    if expected.num_rows != actual.num_rows:
        return False
    for field in expected.schema:
        left, right = expected[field.name].to_pylist(), actual[field.name].to_pylist()
        for a, b in zip(left, right):
            if pa.types.is_floating(field.type) and a is not None and b is not None:
                fmt = '<f' if field.type.bit_width == 32 else '<d'
                if struct.pack(fmt, a) != struct.pack(fmt, b):
                    return False
            elif a != b:
                return False
    return True


def check(corpus, output):
    if pa.__version__ != '21.0.0':
        raise RuntimeError('Use the pinned corpus environment: PyArrow 21.0.0')
    output.mkdir(parents=True, exist_ok=True)
    cp = classpath()
    results = []
    with tempfile.TemporaryDirectory(prefix='orcleader-independent-') as name:
        temp = Path(name)
        (temp / 'IndependentWrite.java').write_text(DRIVER)
        subprocess.run(['javac', '--release', '17', '-cp', cp, '-d', str(temp), str(temp / 'IndependentWrite.java')], check=True)
        for label, relative, columns in CASES:
            parent = corpus / relative
            table = pq.read_table(parent, columns=columns).slice(0, 128)
            # Keep two columns so the default Cartesian search is fully enumerable.
            table = table.select(table.column_names[:2])
            source = output / (label + '.parquet')
            pq.write_table(table, source, compression='zstd', row_group_size=32)
            reports = []
            for run in range(2):
                report_path = output / f'{label}-{run}.json'
                command = ['java', '-Xmx768m', '-cp', cp, 'org.graphtreeheap.orcleader.cli.Main',
                           'oracle', '--input', str(source), '--out', str(report_path),
                           '--temp-dir', str(output / 'scratch')]
                result = subprocess.run(command, capture_output=True, text=True, check=True)
                (output / f'{label}-{run}.log').write_text(result.stdout + result.stderr)
                reports.append(json.loads(report_path.read_text()))
            for first, second in zip(reports[0]['formats'], reports[1]['formats']):
                if not first['complete'] or not second['complete']:
                    raise RuntimeError(label + ': incomplete oracle: ' + json.dumps(first)[:1000])
                a = [m['fileBytes'] for m in first['measurements']]
                b = [m['fileBytes'] for m in second['measurements']]
                if a != b or min(a) != first['oracleBytes']:
                    raise RuntimeError(label + ': oracle sizes are not repeatable')
            parquet_file, orc_file = output / (label + '-written.parquet'), output / (label + '-written.orc')
            subprocess.run(['java', '-Xmx768m', '-cp', str(temp) + ':' + cp, 'IndependentWrite',
                            str(source), str(parquet_file), str(orc_file)], capture_output=True, text=True, check=True)
            if not same_values(table, pq.read_table(parquet_file)) or not same_values(table, orc.read_table(orc_file)):
                raise RuntimeError(label + ': independent Arrow reader found changed values')
            results.append(dict(case=label, parent=relative, parent_sha256=hashlib.sha256(parent.read_bytes()).hexdigest(),
                                selection=dict(first_rows=128, columns=table.column_names),
                                oracle_candidates={f['format']: f['declaredCandidates'] for f in reports[0]['formats']},
                                complete=True, repeated_sizes_equal=True, independent_round_trip=True))
            print(label + ': complete, repeatable, independently verified', flush=True)
    result = dict(status='passed', product_source_sha256=source_hash(), pyarrow=pa.__version__, cases=results)
    (output / 'oracle-check.json').write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--corpus', type=Path, default=PROJECT.parent / 'orcleader-datasets')
    parser.add_argument('--out', type=Path, default=PROJECT / 'target/stages-1-2/oracle')
    args = parser.parse_args()
    check(args.corpus.resolve(), args.out.resolve())
