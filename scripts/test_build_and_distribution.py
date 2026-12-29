import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from build_artifacts import MANIFEST, capture, digest, manifest_classpath, unchanged
from check_corpus import source_hash
from check_distribution import check, read_plan, read_report
from dist import create

ROOT = Path(__file__).resolve().parents[1]


def fixture(root, class_bytes=None):
    (root / 'src').mkdir(); (root / 'src/App.java').write_text('class App {}')
    (root / 'pom.xml').write_text('<project/>')
    target = root / 'target'; (target / 'lib').mkdir(parents=True)
    library = target / 'lib/codec-1.jar'
    with zipfile.ZipFile(library, 'w') as archive:
        archive.writestr('META-INF/MANIFEST.MF', 'Manifest-Version: 1.0\n\n')
    jar = target / 'orcleader-1.0-SNAPSHOT.jar'
    source = source_hash(root)
    with zipfile.ZipFile(jar, 'w') as archive:
        archive.writestr('META-INF/MANIFEST.MF', 'Manifest-Version: 1.0\r\nMain-Class: Noop\r\nClass-Path: lib/codec-1.jar\r\n\r\n')
        archive.writestr('META-INF/orcleader-build.properties', f'format=1\nsource.sha256={source}\n')
        if class_bytes is not None:
            archive.writestr('Noop.class', class_bytes)
    (target / MANIFEST).write_text(f'format=1\nsource.sha256={source}\njar.name={jar.name}\njar.sha256={digest(jar)}\nlibrary.{library.name}={digest(library)}\n')
    (root / 'bin').mkdir(); shutil.copyfile(ROOT / 'bin/orcleader', root / 'bin/orcleader')
    (root / 'docs').mkdir(); (root / 'docs/DISTRIBUTION.md').write_text('Fixture')
    (root / 'evaluation').mkdir(); (root / 'evaluation/requirements.txt').write_text('')
    return jar, library


class BuildInventoryTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name); self.jar, self.library = fixture(self.root)

    def test_inventory_and_embedded_source_stamp_match(self):
        build = capture(self.root / 'target', self.root)
        self.assertEqual(source_hash(self.root), build.fingerprint['source_sha256'])
        self.assertEqual((self.library,), build.libraries)

    def test_unbuilt_source_change_is_rejected(self):
        (self.root / 'src/App.java').write_text('class Broken {}')
        with self.assertRaisesRegex(RuntimeError, 'Sources differ'):
            capture(self.root / 'target', self.root)

    def test_evaluator_rejects_unbuilt_source_before_any_java_command(self):
        import evaluate_release
        (self.root / 'src/App.java').write_text('class Broken {}')
        with patch.object(evaluate_release, 'ROOT', self.root), patch('evaluate_release.subprocess.run') as run:
            with self.assertRaisesRegex(RuntimeError, 'Sources differ'):
                evaluate_release.evaluate(self.root / 'assessment', {}, [])
            run.assert_not_called()

    def test_replaced_application_is_rejected(self):
        self.jar.write_bytes(self.jar.read_bytes() + b'changed')
        with self.assertRaisesRegex(RuntimeError, 'JAR differs'):
            capture(self.root / 'target')

    def test_changed_library_is_rejected(self):
        self.library.write_bytes(b'changed')
        with self.assertRaisesRegex(RuntimeError, 'library differs'):
            capture(self.root / 'target')

    def test_extra_library_is_rejected_and_old_archive_is_preserved(self):
        (self.root / 'target/lib/stale.jar').write_bytes(b'stale')
        archive = self.jar.with_suffix('.zip'); archive.write_bytes(b'previous')
        with self.assertRaisesRegex(RuntimeError, 'inventory differs'):
            create(self.root)
        self.assertEqual(b'previous', archive.read_bytes())

    def test_replaced_library_and_updated_manifest_still_fail_end_check(self):
        build = capture(self.root / 'target', self.root)
        old = digest(self.library); self.library.write_bytes(b'new library')
        manifest = self.root / 'target' / MANIFEST
        manifest.write_text(manifest.read_text().replace(old, digest(self.library)))
        with self.assertRaisesRegex(RuntimeError, 'changed during'):
            unchanged(build, self.root)

    def test_java_build_hook_removes_stale_libraries(self):
        extra = self.root / 'target/lib/stale.jar'; extra.write_bytes(b'stale')
        subprocess.run(['java', '--source', '17', str(ROOT / 'src/build-tools/BuildManifest.java'), 'runtime', str(self.root),
                        str(self.root / 'target' / MANIFEST), str(self.jar)], check=True, capture_output=True)
        self.assertFalse(extra.exists())
        self.assertEqual((self.library,), capture(self.root / 'target', self.root).libraries)

    def test_archive_has_exact_inventory_and_build_manifest(self):
        archive = create(self.root)
        with zipfile.ZipFile(archive) as packed:
            libs = [n for n in packed.namelist() if n.startswith('orcleader/lib/')]
            self.assertEqual(['orcleader/lib/codec-1.jar'], libs)
            self.assertIn('orcleader/' + MANIFEST, packed.namelist())
            self.assertIn('orcleader/evaluation/requirements.txt', packed.namelist())

    def test_archive_readme_links_resolve_after_documentation_consolidation(self):
        (self.root / 'docs/DISTRIBUTION.md').write_text('[Usage](USAGE.md) [Results](RESULTS.md)')
        for name in ('USAGE.md', 'RESULTS.md'):
            (self.root / 'docs' / name).write_text(name)
        with zipfile.ZipFile(create(self.root)) as packed:
            self.assertEqual('[Usage](docs/USAGE.md) [Results](docs/RESULTS.md)',
                             packed.read('orcleader/README.md').decode())

    def test_classpath_unfolding_and_escaping(self):
        self.assertEqual(['lib/a.jar', 'lib/b.jar'], manifest_classpath('Class-Path: lib/a.jar\r\n  lib/b.jar\r\n\r\n'))
        for path in ('../outside.jar', 'lib/../outside.jar', 'lib/a.jar lib/a.jar'):
            with self.assertRaises(RuntimeError):
                manifest_classpath('Class-Path: ' + path + '\n\n')


class DistributionResultsTest(unittest.TestCase):
    def test_broken_packaged_documentation_fails_before_java(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name); fixture(root)
            (root / 'docs/DISTRIBUTION.md').write_text('[Missing report](missing.md)')
            create(root)
            with patch('check_distribution.subprocess.run') as run:
                with self.assertRaisesRegex(RuntimeError, 'Packaged documentation links failed'):
                    check(root)
                run.assert_not_called()
            report = json.loads((root / 'target/distribution-check.json').read_text())
            self.assertEqual('failed', report['status'])
            self.assertIn('missing.md', report['reason'])

    def test_noop_jar_fails_even_with_valid_provenance(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name); classes = root / 'classes'; classes.mkdir()
            source = classes / 'Noop.java'; source.write_text('public class Noop { public static void main(String[] args) {} }')
            subprocess.run(['javac', '--release', '17', str(source)], check=True, capture_output=True)
            project = root / 'project'; project.mkdir(); fixture(project, (classes / 'Noop.class').read_bytes())
            create(project)
            with self.assertRaisesRegex(RuntimeError, 'help does not identify'):
                check(project)
            report = json.loads((project / 'target/distribution-check.json').read_text())
            self.assertEqual('failed', report['status']); self.assertEqual(0, report['commands'][0]['exit_code'])

    def test_successful_process_without_plan_fails(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name); fixture(root); create(root)
            result = subprocess.CompletedProcess([], 0, 'orcleader Usage: plan convert verify', '')
            with patch('check_distribution.subprocess.run', return_value=result):
                with self.assertRaises(FileNotFoundError):
                    check(root)
            self.assertEqual('failed', json.loads((root / 'target/distribution-check.json').read_text())['status'])

    def test_invalid_json_and_missing_output_are_rejected(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name); source = root / 'source.csv'; source.write_text('source')
            for text in ('', 'not json', '[]', '{"status":"verified","rows":3}'):
                with self.assertRaises((ValueError, RuntimeError)):
                    read_report(text, root / 'absent.parquet', source)

    def test_report_must_match_file_bytes_and_checksums(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name); source = root / 'source.csv'; source.write_text('source'); output = root / 'out'; output.write_bytes(b'data')
            report = dict(status='verified', rows=3, fileBytes=4, sourceSha256=digest(source), outputSha256=digest(output))
            self.assertEqual(report, read_report(json.dumps(report), output, source))
            for field, value in [('fileBytes', 5), ('rows', 2), ('outputSha256', 'wrong'), ('sourceSha256', 'wrong')]:
                changed = dict(report); changed[field] = value
                with self.assertRaises(RuntimeError):
                    read_report(json.dumps(changed), output, source)
