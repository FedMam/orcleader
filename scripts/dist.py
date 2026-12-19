#!/usr/bin/env python3
"""Create a portable thin-JAR distribution after mvn package."""
from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parents[1]
if __name__ == '__main__':
    jar = ROOT / 'target/orcleader-1.0-SNAPSHOT.jar'
    libraries = sorted((ROOT / 'target/lib').glob('*.jar'))
    if not jar.is_file() or not libraries:
        raise SystemExit('Build first: mvn package')
    output = ROOT / 'target/orcleader-1.0-SNAPSHOT.zip'
    files = [(jar, jar.name)] + [(p, 'lib/' + p.name) for p in libraries]
    files += [(ROOT / 'bin/orcleader', 'bin/orcleader'), (ROOT / 'docs/DISTRIBUTION.md', 'README.md')]
    files += [(p, 'docs/' + p.name) for p in sorted((ROOT / 'docs').glob('*.md'))]
    files += [(p, 'evaluation/' + p.name) for p in sorted((ROOT / 'evaluation').glob('*.json'))]
    with zipfile.ZipFile(output, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for path, name in files:
            if name == 'README.md':
                archive.writestr('orcleader/' + name, path.read_text().replace('](STAGE-', '](docs/STAGE-'))
            else:
                archive.write(path, 'orcleader/' + name)
    print(output)
