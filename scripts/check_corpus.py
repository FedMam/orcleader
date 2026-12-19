#!/usr/bin/env python3
"""Recheck analyze/full-scan against the sibling locked corpus after mvn test.

Uses only the Python standard library. The corpus itself is verified independently
by its own scripts/verify.py. Output goes to target/stages-1-2.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import xml.etree.ElementTree as ET

PROJECT = Path(__file__).resolve().parents[1]
DRIVER = r'''
import java.io.*;
import java.lang.reflect.*;
import java.nio.file.*;
import java.util.*;
public class FullScanCorpus {
  public static void main(String[] args) throws Exception {
    Method run = Class.forName("org.graphtreeheap.orcleader.cli.Main").getDeclaredMethod("run", String[].class);
    run.setAccessible(true);
    PrintStream console = System.out;
    for (String line : Files.readAllLines(Path.of(args[0]))) {
      String[] parts = line.split("\t");
      int code = 0;
      String error = "";
      System.setOut(new PrintStream(OutputStream.nullOutputStream()));
      try {
        code = (Integer) run.invoke(null, (Object) new String[]{"analyze", "--input", parts[0],
            "--json", parts[1], "--sample-rows", "4096", "--windows", "4", "--full-scan",
            "--scan-max-entries", "10000", "--scan-max-key-bytes", "1048576",
            "--max-exact-distinct", "1000", "--max-exact-total", "10000"});
      } catch (InvocationTargetException e) {
        code = 1;
        error = e.getCause().getClass().getSimpleName() + ": " + e.getCause().getMessage();
      } finally { System.setOut(console); }
      console.println(code + "\t" + error.replace('\t', ' ').replace('\n', ' '));
    }
  }
}
'''


def classpath():
    report = next((PROJECT / 'target/surefire-reports').glob('TEST-*.xml'), None)
    if report is None:
        raise RuntimeError('Run mvn test first')
    return next(p.attrib['value'] for p in ET.parse(report).findall('./properties/property')
                if p.attrib['name'] == 'java.class.path')


def source_hash(project=PROJECT):
    digest = hashlib.sha256()
    for path in sorted((project / 'src').rglob('*')):
        if path.is_file():
            digest.update(str(path.relative_to(project)).encode())
            digest.update(path.read_bytes())
    digest.update((project / 'pom.xml').read_bytes())
    return digest.hexdigest()


def check(corpus, output):
    manifest_bytes = (corpus / 'manifest.json').read_bytes()
    manifest = json.loads(manifest_bytes)
    expected = json.loads((corpus / 'expected/synthetic.json').read_text())
    entries = [e for e in manifest['artifacts'] if e['origin'] in ('real-sample', 'synthetic')]
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='orcleader-full-scan-') as name:
        temp = Path(name)
        (temp / 'FullScanCorpus.java').write_text(DRIVER)
        request = temp / 'inputs.tsv'
        request.write_text(''.join(f'{corpus / e["path"]}\t{output / (str(i) + ".json")}\n'
                                   for i, e in enumerate(entries)))
        subprocess.run(['javac', '--release', '17', '-d', str(temp), str(temp / 'FullScanCorpus.java')], check=True)
        result = subprocess.run(['java', '-Xmx768m', '-cp', str(temp) + ':' + classpath(),
                                 'FullScanCorpus', str(request)], text=True, capture_output=True, check=True)
    (output / 'stderr.txt').write_text(result.stderr)
    lines = result.stdout.splitlines()
    if len(lines) != len(entries):
        raise RuntimeError('Missing corpus outcomes')
    rejects = {'reject_timestamp_precision': ('precision', 'no readable flat columns'),
               'reject_unsupported_schema': ('no readable flat columns',),
               'reject_empty_input': ('no rows', 'no row groups'),
               'reject_multiline_csv': ('unclosed CSV quote',)}
    cases = []
    paired = {}
    pair_checks = 0
    for index, (entry, line) in enumerate(zip(entries, lines)):
        code, error = line.split('\t', 1)
        issues = []
        if entry['expected_behavior'] != 'analyze_success':
            if code == '0' or not any(s in error for s in rejects[entry['expected_behavior']]):
                issues.append('unexpected rejection behavior: ' + error)
        elif code != '0':
            issues.append(error)
        else:
            report = json.loads((output / f'{index}.json').read_text())
            full = report['fullScan']
            if not full['complete'] or ('rows' in entry and full['rows'] != entry['rows']):
                issues.append('full scan did not cover all source rows')
            if entry['origin'] == 'synthetic' and entry['id'] in expected:
                for name, reference in expected[entry['id']]['columns'].items():
                    actual = full['columns'][name]
                    if actual['nulls'] != reference['null_count']:
                        issues.append(name + ': full null count differs')
                    difference = abs(actual['distinct'] - reference['distinct_non_null'])
                    tolerance = 0 if actual['distinctExact'] else max(2, reference['distinct_non_null'] * 0.04)
                    if difference > tolerance:
                        issues.append(name + ': full distinct count differs beyond tolerance')
            identity = {name: {key: value[key] for key in ('rows', 'nulls', 'distinct', 'distinctExact')}
                        for name, value in full['columns'].items()}
            if entry['id'] in paired:
                pair_checks += 1
                if identity != paired[entry['id']]:
                    issues.append('paired formats disagree on full-source counts/cardinality')
            else:
                paired[entry['id']] = identity
            sample = report['sample']
            if sum(w['rows'] for w in sample['windows']) != sample['rows']:
                issues.append('sample intervals do not cover the sample')
        cases.append(dict(path=entry['path'], passed=not issues, issues=issues))
    result = dict(status='passed' if all(c['passed'] for c in cases) else 'failed',
                  checked=len(cases), passed=sum(c['passed'] for c in cases), paired_comparisons=pair_checks,
                  manifest_sha256=hashlib.sha256(manifest_bytes).hexdigest(),
                  product_source_sha256=source_hash(),
                  project_commit=subprocess.check_output(['git', '-C', str(PROJECT), 'rev-parse', 'HEAD'], text=True).strip(),
                  worktree_dirty=bool(subprocess.check_output(['git', '-C', str(PROJECT), 'status', '--porcelain'], text=True)),
                  cardinality_tolerance='exact when exact; otherwise 4% (validation tolerance, not a confidence guarantee)',
                  cases=cases)
    (output / 'corpus-check.json').write_text(json.dumps(result, indent=2) + '\n')
    print(f'{result["passed"]}/{result["checked"]} full-scan corpus checks passed', flush=True)
    if result['status'] != 'passed':
        for case in cases:
            if not case['passed']:
                print(case)
        raise SystemExit(1)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--corpus', type=Path, default=PROJECT.parent / 'orcleader-datasets')
    parser.add_argument('--out', type=Path, default=PROJECT / 'target/stages-1-2/full-scan')
    args = parser.parse_args()
    check(args.corpus.resolve(), args.out.resolve())
