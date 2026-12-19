"""Validate the build-time source stamp and the exact runtime artifact inventory."""
from dataclasses import dataclass
import hashlib
from pathlib import Path
import zipfile
from check_corpus import source_hash

MANIFEST = 'runtime-manifest.properties'
STAMP = 'META-INF/orcleader-build.properties'


def digest(path):
    value = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            value.update(block)
    return value.hexdigest()


def properties(text):
    result = {}
    for line in text.splitlines():
        if not line or line.startswith('#'):
            continue
        key, separator, value = line.partition('=')
        if not separator or key in result:
            raise RuntimeError('Invalid/duplicate build manifest entry')
        result[key] = value
    return result


def manifest_classpath(text):
    unfolded = text.replace('\r\n', '\n').replace('\n ', '')
    headers = dict(line.split(': ', 1) for line in unfolded.split('\n\n', 1)[0].splitlines() if ': ' in line)
    names = headers.get('Class-Path', '').split()
    if len(names) != len(set(names)) or any(not name.startswith('lib/') or '/' in name[4:] or '\\' in name
                                          or not name.endswith('.jar') for name in names):
        raise RuntimeError('Invalid runtime Class-Path')
    return names


@dataclass(frozen=True)
class Build:
    directory: Path
    jar: Path
    libraries: tuple
    fingerprint: dict


def capture(directory, project=None):
    directory = Path(directory)
    path = directory / MANIFEST
    if not path.is_file():
        raise RuntimeError('Missing runtime build manifest; run mvn package')
    metadata = properties(path.read_text())
    mandatory = {'format', 'jar.name', 'jar.sha256', 'source.sha256'}
    if not mandatory.issubset(metadata) or metadata['format'] != '1' or any(k not in mandatory and not k.startswith('library.') for k in metadata):
        raise RuntimeError('Unsupported runtime build manifest')
    name = metadata['jar.name']
    if Path(name).name != name or '\\' in name or not name.endswith('.jar'):
        raise RuntimeError('Invalid application JAR name')
    jar = directory / name
    if digest(jar) != metadata['jar.sha256']:
        raise RuntimeError('Application JAR differs from build manifest; rebuild')
    with zipfile.ZipFile(jar) as archive:
        stamp = properties(archive.read(STAMP).decode())
        names = manifest_classpath(archive.read('META-INF/MANIFEST.MF').decode())
    if stamp != {'format': '1', 'source.sha256': metadata['source.sha256']}:
        raise RuntimeError('JAR source stamp differs from runtime manifest')
    if project is not None and source_hash(Path(project)) != metadata['source.sha256']:
        raise RuntimeError('Sources differ from packaged JAR; run mvn package')
    expected = {key[len('library.'):]: value for key, value in metadata.items() if key.startswith('library.')}
    actual = {p.name for p in (directory / 'lib').glob('*.jar')}
    if actual != set(expected) or set(names) != {'lib/' + name for name in expected}:
        raise RuntimeError('Runtime library inventory differs from manifest; run mvn package')
    libraries = tuple(directory / name for name in names)
    for library in libraries:
        if digest(library) != expected[library.name]:
            raise RuntimeError('Runtime library differs from build manifest: ' + library.name)
    return Build(directory, jar, libraries, dict(source_sha256=metadata['source.sha256'], jar_sha256=metadata['jar.sha256'],
                  libraries=expected, manifest_sha256=digest(path)))


def unchanged(build, project=None):
    if capture(build.directory, project).fingerprint != build.fingerprint:
        raise RuntimeError('Build artifacts changed during operation')
