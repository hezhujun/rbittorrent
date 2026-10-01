#!/usr/bin/env python3
"""Check actual Rust response serialization against the shared TypeScript contracts.
Default: read-only fixture check, then targeted Vitest. --update: export actual
Rust DTOs to a new candidate, require TypeScript acceptance, print the diff, and
atomically replace the versioned fixture. No npm install or network is performed.
"""
import argparse
import difflib
import os
from pathlib import Path
import subprocess
import tempfile

FIXTURE = Path('tests/resources/api-contracts-v1.json')
WEB_TEST = 'app/lib/contracts/shared-fixture.test.ts'


def run(command, cwd, env):
    subprocess.run(command, cwd=cwd, env=env, check=True)


def rust(root, env, export=False):
    command = ['cargo', 'test', '--locked', '--offline', '--bin', 'rbittorrent-service']
    if export:
        command += ['contract_tests::api_contract_export_candidate', '--', '--ignored', '--exact']
    else:
        command += ['contract_tests::api_contract_fixture_']
    run(command, root, env)


def frontend(root, env):
    run(['npm', 'test', '--', WEB_TEST], root / 'web', env)


def check(root, update=False):
    env = os.environ.copy()
    # A caller-provided candidate must not bypass the checked-in default check.
    for key in ('RBITTORRENT_API_CONTRACT_INPUT', 'RBITTORRENT_API_CONTRACT_OUTPUT'):
        env.pop(key, None)
    if not update:
        rust(root, env)
        frontend(root, env)
        return
    # Same parent filesystem makes replace atomic. Export uses create_new.
    target = root / FIXTURE
    with tempfile.TemporaryDirectory(prefix='.api-contract-candidate-', dir=target.parent) as directory:
        candidate = Path(directory) / 'candidate.json'
        export_env = dict(env, RBITTORRENT_API_CONTRACT_OUTPUT=str(candidate))
        rust(root, export_env, export=True)
        if not candidate.is_file() or candidate.is_symlink():
            raise RuntimeError('Rust exporter did not create a regular candidate')
        frontend(root, dict(env, RBITTORRENT_API_CONTRACT_INPUT=str(candidate)))
        before = target.read_text() if target.exists() else ''
        after = candidate.read_text()
        print(''.join(difflib.unified_diff(before.splitlines(True), after.splitlines(True),
                                        fromfile=str(FIXTURE), tofile=str(FIXTURE))), end='')
        os.replace(candidate, target)
    rust(root, env)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--update', action='store_true', help='explicitly regenerate only after frontend validation')
    args = parser.parse_args()
    root = Path(__file__).resolve().parent.parent
    check(root, args.update)


if __name__ == '__main__':
    main()
