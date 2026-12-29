#!/usr/bin/env python3
"""Create a portable thin-JAR distribution from a verified build inventory."""
from pathlib import Path
import zipfile
from build_artifacts import MANIFEST, capture, unchanged

ROOT = Path(__file__).resolve().parents[1]


def create(root=ROOT):
    build = capture(root / 'target', root)
    output = root / 'target' / (build.jar.stem + '.zip')
    staging = output.with_suffix('.zip.tmp')
    files = [(build.jar, build.jar.name), (build.directory / MANIFEST, MANIFEST)]
    files += [(path, 'lib/' + path.name) for path in build.libraries]
    files += [(root / 'bin/orcleader', 'bin/orcleader'), (root / 'docs/DISTRIBUTION.md', 'README.md')]
    files += [(p, 'docs/' + p.name) for p in sorted((root / 'docs').glob('*.md'))]
    files += [(p, 'evaluation/' + p.name) for p in sorted((root / 'evaluation').glob('*.json'))]
    files.append((root / 'evaluation/requirements.txt', 'evaluation/requirements.txt'))
    try:
        with zipfile.ZipFile(staging, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
            for path, name in files:
                if name == 'README.md':
                    archive.writestr('orcleader/' + name, path.read_text().replace('](USAGE.md)', '](docs/USAGE.md)').replace('](RESULTS.md)', '](docs/RESULTS.md)'))
                else:
                    archive.write(path, 'orcleader/' + name)
        unchanged(build, root)
        staging.replace(output)
    finally:
        staging.unlink(missing_ok=True)
    return output


if __name__ == '__main__':
    print(create())
