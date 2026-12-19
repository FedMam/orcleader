#!/usr/bin/env python3
"""Frozen held-out release assessment. Never tunes the product or reuses development cases."""
import argparse
import csv
from decimal import Decimal
import hashlib
import io
import json
import math
import os
from pathlib import Path
import platform
import random
import re
import signal
import statistics
import subprocess
import time
import urllib.request
import zipfile
from build_artifacts import capture, unchanged

ROOT = Path(__file__).resolve().parents[1]
PROTOCOL = ROOT / 'evaluation/protocol-v1.json'


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def percentile(values, probability):
    if not values or any(not math.isfinite(v) or v < 0 for v in values):
        raise ValueError('Metrics must contain finite nonnegative observations')
    return sorted(values)[math.ceil(probability * len(values)) - 1]


def summarize(cases, protocol):
    result = {}
    for fmt in ('parquet', 'orc'):
        attempted = [c for c in cases if c['format'] == fmt]
        good = [c for c in attempted if c['status'] == 'passed']
        errors = [c['prediction_error'] for c in good]
        regrets = [c['regret'] for c in good if c['regret'] is not None]
        group = dict(attempted=len(attempted), passed=len(good), failed=len(attempted) - len(good),
                     complete_samples=sum(c['complete_sample'] for c in good), partial_samples=sum(not c['complete_sample'] for c in good),
                     regret_examples=len(regrets), unreliable=sum(c['unreliable'] for c in good), incomplete_search=sum(not c['search_complete'] for c in good),
                     incomplete_full_configuration_search=sum(not c['full_configuration_search_complete'] for c in good))
        for name, values in [('prediction', errors), ('regret', regrets)]:
            group[name + '_median'] = statistics.median(values) if values else None
            group[name + '_p95'] = percentile(values, .95) if values else None
        group['minimum_fraction'] = sum(v == 0 for v in regrets) / len(regrets) if regrets else None
        group['passed_gates'] = (len(attempted) == len(protocol['small_cases']) + len(protocol['large_cases'])
                                 and len(good) == len(attempted) and len(regrets) == len(protocol['small_cases'])
                                 and all(group[name + '_' + metric] is not None and group[name + '_' + metric] <= protocol[name + '_' + metric + '_limit']
                                         for name in ('prediction', 'regret') for metric in ('median', 'p95')))
        result[fmt] = group
    return result


def fetch(protocol, cache):
    cache.mkdir(parents=True, exist_ok=True)
    sources = {}
    for source in protocol['sources']:
        path = cache / (source['id'] + '.zip')
        if not path.exists():
            with urllib.request.urlopen(source['url'], timeout=60) as response:
                data = response.read(2 << 20)
            if hashlib.sha256(data).hexdigest() != source['sha256']:
                raise RuntimeError('Downloaded source checksum mismatch: ' + source['id'])
            path.write_bytes(data)
        if digest(path) != source['sha256']:
            raise RuntimeError('Cached source checksum mismatch: ' + source['id'])
        sources[source['id']] = path
    return sources


def prepare(protocol, sources, output):
    import pyarrow as pa
    import pyarrow.parquet as pq
    if pa.__version__ != '21.0.0':
        raise RuntimeError('Use pinned PyArrow 21.0.0')
    output.mkdir()
    tables = {}
    with zipfile.ZipFile(sources['wine']) as archive:
        rows = list(csv.DictReader(io.StringIO(archive.read('winequality-white.csv').decode()), delimiter=';'))
    tables['wine-white'] = pa.table({name: pa.array([float(r[name]) for r in rows], type=pa.float64()) for name in ('alcohol', 'density')})
    with zipfile.ZipFile(sources['abalone']) as archive:
        rows = list(csv.reader(io.StringIO(archive.read('abalone.data').decode())))
    tables['abalone'] = pa.table({'sex': [r[0] for r in rows], 'length': pa.array([float(r[1]) for r in rows], type=pa.float64())})
    rng = random.Random(protocol['seed'])
    tables['null-constant'] = pa.table({'constant': pa.array([None if i % 7 == 0 else 31 for i in range(2000)], type=pa.int32()),
                                        'empty': pa.array([None] * 2000, type=pa.string())})
    tables['numeric-runs'] = pa.table({'run': pa.array([i // 37 for i in range(3072)], type=pa.int32()),
                                       'walk': pa.array([i * 19 - 100000 for i in range(3072)], type=pa.int64())})
    tables['uuid-prefix'] = pa.table({'uuid': [f'{rng.getrandbits(128):032x}' for _ in range(1536)],
                                      'prefix': ['customer/region/' + str(rng.randrange(47)) for _ in range(1536)]})
    tables['decimal-time'] = pa.table({'amount': pa.array([None if i % 17 == 0 else Decimal(rng.randrange(-10**12, 10**12)).scaleb(-4) for i in range(4096)], type=pa.decimal128(18, 4)),
                                       'time': pa.array([i * 1000001 - 2208988800000000 for i in range(4096)], type=pa.timestamp('us'))})
    floats = [None, 0.0, -0.0, float('nan'), float('inf'), float('-inf'), 1.25, -19.5]
    tables['special-floats'] = pa.table({'f': pa.array([floats[i % 8] for i in range(1024)], type=pa.float32()),
                                        'd': pa.array([floats[(i // 13) % 8] for i in range(1024)], type=pa.float64())})
    tables['large-periodic'] = pa.table({'id': pa.array([i // 29 for i in range(131072)], type=pa.int32()),
                                         'text': [None if i % 19 == 0 else 'route/' + str((i // 257) % 113) for i in range(131072)]})
    texts = []
    for i in range(147456):
        region = i // 49152
        texts.append(None if i % 23 == 0 else ('short/' + str(i % 11) if region == 0 else
                     'shared/prefix/' + str(rng.randrange(500)) if region == 1 else 'tail/' + f'{rng.getrandbits(128):032x}' * 3))
    tables['large-regimes'] = pa.table({'id': pa.array([i * 3 for i in range(147456)], type=pa.int32()), 'text': texts})
    if set(tables) != set(protocol['small_cases'] + protocol['large_cases']):
        raise RuntimeError('Generator case set differs from protocol')
    manifest = []
    for name in protocol['small_cases'] + protocol['large_cases']:
        path = output / (name + '.parquet'); pq.write_table(tables[name], path, compression='zstd', row_group_size=1024)
        manifest.append(dict(case=name, path=str(path), sha256=digest(path), rows=len(tables[name]), schema=str(tables[name].schema),
                             oracle=name in protocol['small_cases']))
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


def parse_rss(text, system):
    pattern = r'(\d+)\s+maximum resident set size' if system == 'Darwin' else r'Maximum resident set size \(kbytes\):\s*(\d+)'
    values = re.findall(pattern, text)
    return int(values[-1]) * (1 if system == 'Darwin' else 1024) if values else None


def validate_resources(metrics, timeout, protocol):
    if metrics['timed_out'] or metrics['seconds'] > timeout:
        raise RuntimeError('Phase wall-time budget exceeded')
    if metrics['exit_code']:
        raise RuntimeError('Phase returned nonzero exit code')
    rss = metrics['peak_rss_bytes']
    if type(rss) is not int or rss < 0:
        raise RuntimeError('Phase RSS measurement is missing/invalid')
    if rss > protocol['rss_limit_mib'] << 20:
        raise RuntimeError('Phase RSS budget exceeded')


def profile(command, prefix, timeout, protocol):
    stdout, stderr = prefix.with_suffix('.stdout'), prefix.with_suffix('.stderr')
    system = platform.system()
    timer = ['/usr/bin/time', '-l'] if system == 'Darwin' else ['/usr/bin/time', '-v']
    started = time.monotonic()
    timed_out = False
    with stdout.open('w') as out, stderr.open('w') as err:
        process = subprocess.Popen(timer + command, stdout=out, stderr=err, start_new_session=True)
        try:
            code = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            code = process.wait()
    metrics = dict(seconds=time.monotonic() - started, peak_rss_bytes=parse_rss(stderr.read_text(), system),
                   exit_code=code, timed_out=timed_out, command=command)
    prefix.with_suffix('.resources.json').write_text(json.dumps(metrics, indent=2) + '\n')
    validate_resources(metrics, timeout, protocol)
    return stdout.read_text(), metrics


def evaluate(output, protocol, manifest):
    import pyarrow.parquet as pq
    import pyarrow.orc as orc
    from check_oracle import same_values
    build = capture(ROOT / 'target', ROOT)
    jar = build.jar
    cp = os.pathsep.join(map(str, (jar, *build.libraries)))
    subprocess.run(['javac', '--release', '17', '-cp', cp, '-d', str(output), str(ROOT / 'evaluation/EvaluationDriver.java')], check=True)
    java = ['java', '-Xmx' + str(protocol['heap_mib']) + 'm']
    cli = java + ['-jar', str(jar)]
    helper = java + ['-cp', str(output) + os.pathsep + cp, 'org.graphtreeheap.orcleader.convert.EvaluationDriver']
    source_before = build.fingerprint['source_sha256']
    results = []
    frozen = dict(product_source_sha256=source_before, build_artifacts=build.fingerprint, protocol_sha256=digest(PROTOCOL),
                  generator_and_evaluator_sha256=digest(Path(__file__)), helper_sha256=digest(ROOT / 'evaluation/EvaluationDriver.java'),
                  platform=platform.platform(), machine=platform.machine(), processors=os.cpu_count(),
                  java=subprocess.run(['java', '-version'], capture_output=True, text=True, check=True).stderr)
    compiled_helper = {str(p.relative_to(output)): digest(p) for p in (output / 'org').rglob('*.class')}
    scripts = {str(p.relative_to(ROOT)): digest(p) for p in (ROOT / 'scripts').glob('*.py')}
    frozen.update(compiled_helper_sha256=compiled_helper, scripts_sha256=scripts)
    (output / 'frozen.json').write_text(json.dumps(frozen, indent=2) + '\n')
    for entry in manifest:
        for fmt in ('parquet', 'orc'):
            folder = output / (entry['case'] + '-' + fmt); folder.mkdir()
            case = dict(case=entry['case'], format=fmt, source_format='parquet', source_sha256=entry['sha256'], status='failed')
            try:
                saved, converted = folder / 'plan.json', folder / ('selected.' + fmt)
                phases = {}
                _, phases['plan'] = profile(cli + ['plan', '--format', fmt, '--input', entry['path'], '--out', str(saved),
                            '--temp-dir', str(folder / 'scratch')], folder / 'plan', protocol['phase_timeout_seconds'], protocol)
                raw, phases['convert'] = profile(cli + ['convert', '--plan', str(saved), '--out', str(converted), '--json'], folder / 'convert', protocol['phase_timeout_seconds'], protocol)
                receipt = json.loads(raw)
                raw, phases['verify'] = profile(cli + ['verify', '--plan', str(saved), '--file', str(converted), '--json'], folder / 'verify', protocol['phase_timeout_seconds'], protocol)
                if receipt != json.loads(raw) or receipt['status'] != 'verified' or receipt['predictionScope'] != 'output-schema-and-metadata-v1':
                    raise RuntimeError('Conversion/verify/forecast scope mismatch')
                _, phases['evidence'] = profile(helper + [fmt, entry['path'], str(saved), str(converted), str(folder), str(entry['oracle']).lower(),
                            str(protocol['oracle_max_candidates']), str(protocol['oracle_timeout_seconds'])], folder / 'evidence', protocol['phase_timeout_seconds'], protocol)
                evidence = json.loads((folder / 'evidence.json').read_text())
                expected = pq.read_table(entry['path'])
                for file in (converted, folder / ('fixed.' + fmt), folder / ('defaults.' + fmt)):
                    actual = pq.read_table(file) if fmt == 'parquet' else orc.read_table(file)
                    if not same_values(expected, actual):
                        raise RuntimeError('Independent decoded values differ: ' + file.name)
                    if fmt == 'parquet' and not expected.schema.equals(actual.schema, check_metadata=False):
                        raise RuntimeError('Parquet logical schema/nullability changed')
                if digest(Path(entry['path'])) != entry['sha256']:
                    raise RuntimeError('Input changed')
                if entry['oracle'] and not evidence['oracleComplete']:
                    raise RuntimeError('Small-case oracle was incomplete')
                regret = (receipt['fileBytes'] - evidence['oracleBytes']) / evidence['oracleBytes'] if evidence['oracleComplete'] else None
                if regret is not None and regret < 0:
                    raise RuntimeError('Selected file outside measured oracle or inconsistent size')
                plan = json.loads(saved.read_text())
                search_complete = plan['search']['columnSearchComplete'] if fmt == 'parquet' else plan['searchComplete']
                warnings = plan['outputForecast']['warnings'] if fmt == 'parquet' else plan['warnings']
                if fmt == 'parquet':
                    warnings += next(l['warnings'] for l in plan['layouts'] if l['id'] == plan['selectedLayoutId'])
                unreliable = any(any(word in w for word in ('unreliable', 'unavailable', 'extrapolat', 'heterogeneous', 'uncertainty')) for w in warnings)
                baselines = dict(source=Path(entry['path']).stat().st_size, library_defaults=evidence['defaultBytes'], fixed=evidence['fixedBytes'])
                case.update(status='passed', rows=entry['rows'], actual_bytes=receipt['fileBytes'], predicted_bytes=receipt['predictedBytes'],
                            prediction_error=receipt['predictionRelativeError'], complete_sample=plan['sampling']['completeInput'],
                            oracle_bytes=evidence['oracleBytes'], oracle_candidates=len(evidence['trials']), regret=regret,
                            baselines=baselines, savings={k: (v - receipt['fileBytes']) / v for k, v in baselines.items()},
                            best_measured_bytes=min([receipt['fileBytes'], evidence['defaultBytes'], evidence['fixedBytes']]),
                            search_complete=search_complete, full_configuration_search_complete=False if fmt == 'parquet' else search_complete,
                            unreliable=unreliable, warnings=warnings, phases=phases, independent_round_trip=True)
            except Exception as error:
                case['reason'] = str(error)
            results.append(case)
            print(entry['case'], fmt, case['status'], case.get('prediction_error', case.get('reason')), flush=True)
            (output / 'cases.json').write_text(json.dumps(results, indent=2) + '\n')
    negatives = []
    import pyarrow as pa
    for name, table in [('empty', pa.table({'id': pa.array([], type=pa.int32())})),
                        ('nested', pa.table({'value': [{'child': 1}]}))]:
        path = output / (name + '.parquet'); pq.write_table(table, path)
        for fmt in ('parquet', 'orc'):
            saved = output / (name + '-' + fmt + '.json')
            checked = subprocess.run(cli + ['plan', '--format', fmt, '--input', str(path), '--out', str(saved)], capture_output=True, text=True, timeout=protocol['phase_timeout_seconds'])
            negatives.append(dict(case=name, format=fmt, passed=checked.returncode != 0 and not saved.exists(), diagnostic=checked.stderr))
    unchanged(build, ROOT)
    if (frozen['protocol_sha256'] != digest(PROTOCOL)
            or frozen['helper_sha256'] != digest(ROOT / 'evaluation/EvaluationDriver.java')
            or scripts != {str(p.relative_to(ROOT)): digest(p) for p in (ROOT / 'scripts').glob('*.py')}
            or compiled_helper != {str(p.relative_to(output)): digest(p) for p in (output / 'org').rglob('*.class')}):
        raise RuntimeError('Evaluation code/protocol changed during evaluation')
    summary = summarize(results, protocol)
    report = dict(status='passed' if all(g['passed_gates'] for g in summary.values()) and all(n['passed'] for n in negatives) else 'failed', frozen=frozen,
                  protocol=protocol, formats=summary, cases=results, expected_rejections=negatives,
                  limits='Small fixed held-out suite, not a population confidence statement; startup/OS cache included, no cold-I/O claim.')
    (output / 'release-check.json').write_text(json.dumps(report, indent=2) + '\n')
    if report['status'] != 'passed':
        raise SystemExit('Release criteria not met; see ' + str(output / 'release-check.json'))
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, default=ROOT / 'target/stage6')
    parser.add_argument('--downloads', type=Path, default=ROOT / 'target/stage6-downloads')
    args = parser.parse_args()
    output = args.out.resolve(); output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise SystemExit('Use a new empty --out directory to preserve evaluation evidence')
    protocol = json.loads(PROTOCOL.read_text())
    manifest = prepare(protocol, fetch(protocol, args.downloads.resolve()), output / 'inputs')
    evaluate(output, protocol, manifest)
