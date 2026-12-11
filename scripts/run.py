#!/usr/bin/env python3
"""Run the local CLI with the dependencies recorded by mvn test."""
import subprocess
import sys
from check_corpus import classpath

if __name__ == '__main__':
    raise SystemExit(subprocess.call(['java', '-Xmx768m', '-cp', classpath(),
                                     'org.graphtreeheap.orcleader.cli.Main', *sys.argv[1:]]))
