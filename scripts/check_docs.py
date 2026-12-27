#!/usr/bin/env python3
"""Check local Markdown links in README/docs without network or sibling-workspace files."""
import argparse
from pathlib import Path
import re
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
INLINE = re.compile(r'!?\[[^\]\n]*\]\(\s*(?:<([^>\n]+)>|([^\s)]+))')
REFERENCE = re.compile(r'^\s{0,3}\[[^\]]+\]:\s*(?:<([^>\n]+)>|(\S+))')


def check(root):
    root = root.resolve()
    issues = []
    documents = [root / 'README.md', *sorted((root / 'docs').rglob('*.md'))]
    for document in documents:
        if not document.is_file():
            issues.append(f'{document.relative_to(root)}: missing document')
            continue
        fence = None
        for number, line in enumerate(document.read_text().splitlines(), 1):
            stripped = line.lstrip()
            if stripped.startswith(('```', '~~~')):
                marker = stripped[:3]
                if fence is None:
                    fence = marker
                elif fence == marker:
                    fence = None
                continue
            if fence:
                continue
            line = re.sub(r'`[^`]*`', '', line)
            links = list(INLINE.finditer(line))
            reference = REFERENCE.match(line)
            if reference:
                links.append(reference)
            for match in links:
                target = match.group(1) or match.group(2)
                parsed = urlsplit(target)
                if parsed.scheme or parsed.netloc or not parsed.path:
                    continue
                resolved = (document.parent / unquote(parsed.path)).resolve()
                if not resolved.is_relative_to(root):
                    reason = 'target is outside the repository'
                elif not resolved.exists():
                    reason = 'target does not exist'
                else:
                    continue
                issues.append(f'{document.relative_to(root)}:{number}: {target}: {reason}')
    return issues


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=ROOT)
    args = parser.parse_args()
    issues = check(args.root)
    if issues:
        raise SystemExit('\n'.join(issues))
    print('Local documentation links passed')
