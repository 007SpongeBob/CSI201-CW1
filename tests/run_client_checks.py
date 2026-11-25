"""Capture reproducible client-module results without labelling them official.

Run from Codes: python3 tests/run_client_checks.py --output ../Documentation/client_checks.log
Use the examiner container and record its image ID separately for assessed evidence.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import platform
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    target = Path(args.output).resolve()
    header = [
        'CLIENT MODULE CHECKS - scripted TCP peer, NOT paired-server acceptance',
        'Timestamp UTC: ' + datetime.now(timezone.utc).isoformat(),
        'Python: ' + sys.version.replace('\n', ' '),
        'Platform: ' + platform.platform(),
        'Container marker /.dockerenv: ' + str(Path('/.dockerenv').exists()),
        'Command: python3 -m unittest discover -s tests -v',
        'Image provenance: record docker image inspect / container inspect externally.',
    ]
    for path in sorted(list(root.glob('*.py')) + list((root / 'tests').glob('*.py'))):
        header.append(f'SHA256 {path.relative_to(root).as_posix()} {hashlib.sha256(path.read_bytes()).hexdigest()}')
    result = subprocess.run([sys.executable, '-m', 'unittest', 'discover', '-s', 'tests', '-v'],
                            cwd=root, capture_output=True, text=True, encoding='utf-8',
                            env=dict(os.environ, PYTHONIOENCODING='utf-8', PYTHONUTF8='1'), timeout=120)
    log = '\n'.join(header) + '\n\n' + result.stdout + result.stderr + f'\nExit status: {result.returncode}\n'
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(log, encoding='utf-8')
    print(log, end='')
    return result.returncode


if __name__ == '__main__':
    raise SystemExit(main())
