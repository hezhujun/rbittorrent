#!/usr/bin/env python3
"""Local release identity, source export and comparison; never deploys or pushes."""
import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess
import tarfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]
SEMVER = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\Z")


def version(value):
    if not SEMVER.fullmatch(value):
        raise ValueError('expected stable MAJOR.MINOR.PATCH (for example 0.2.0)')
    return value


def git(root, *args):
    import os
    env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}
    return subprocess.check_output(['git', '-C', str(root), *args], env=env, stderr=subprocess.PIPE)


def validate(read):
    current = version(read('VERSION').decode().strip())
    cargo = tomllib.loads(read('Cargo.toml').decode())['package']['version']
    lock = tomllib.loads(read('Cargo.lock').decode())
    rust = [p['version'] for p in lock['package'] if p['name'] == 'rbittorrent']
    web = json.loads(read('web/package.json'))['version']
    web_lock = json.loads(read('web/package-lock.json'))
    values = [cargo, *rust, web, web_lock['version'], web_lock['packages']['']['version']]
    if len(rust) != 1 or any(v != current for v in values):
        raise ValueError('VERSION, Cargo and Web package/lock versions must agree')
    if f'## {current} ' not in read('CHANGELOG.md').decode():
        raise ValueError('CHANGELOG.md needs an entry for this version')
    return current


def release_ref(root, value):
    tag = 'v' + version(value.removeprefix('v'))
    ref = 'refs/tags/' + tag
    commit = git(root, 'rev-parse', '--verify', ref + '^{commit}').decode().strip()
    return tag, ref, commit


def check(root, released=False):
    current = validate(lambda p: (root / p).read_bytes())
    if released:
        if not (root / '.git').exists():
            raise ValueError('release check requires the repository checkout')
        if git(root, 'status', '--porcelain', '--untracked-files=all').strip():
            raise ValueError('release check requires a clean working tree')
        _, _, commit = release_ref(root, current)
        if commit != git(root, 'rev-parse', 'HEAD').decode().strip():
            raise ValueError('version tag does not point at HEAD; create the tag after committing')
    return current


def archive(root, value, output):
    tag, ref, commit = release_ref(root, value)
    current = validate(lambda p: git(root, 'show', commit + ':' + p))
    if tag != 'v' + current:
        raise ValueError('tag and tagged VERSION disagree')
    metadata = dict(version=current, commit=commit, dirty=False)
    prefix = f'rbittorrent-{current}/'
    if b'.release.json' in git(root, 'ls-tree', '--name-only', commit, '--', '.release.json').splitlines():
        raise ValueError('tag contains reserved .release.json; refuse duplicate identity')
    raw = git(root, 'archive', '--format=tar', '--prefix=' + prefix, commit)
    data = io.BytesIO(raw)
    with tarfile.open(fileobj=data, mode='a') as tar:
        payload = (json.dumps(metadata, indent=2) + '\n').encode()
        item = tarfile.TarInfo(prefix + '.release.json')
        item.size = len(payload)
        item.mode = 0o644
        item.mtime = int(git(root, 'show', '-s', '--format=%ct', commit).strip())
        tar.addfile(item, io.BytesIO(payload))
    compressed = gzip.compress(data.getvalue(), mtime=0)
    output = Path(output)
    receipt = output.with_name(output.name + '.json')
    if output.exists() or receipt.exists():
        raise ValueError('output archive or receipt already exists; refusing overwrite')
    with output.open('xb') as f:
        f.write(compressed)
    receipt.write_text(json.dumps({**metadata, 'tag': tag, 'archive': output.name,
        'sha256': hashlib.sha256(compressed).hexdigest()}, indent=2) + '\n')
    return metadata


def compare(root, before, after):
    old, old_ref, old_commit = release_ref(root, before)
    new, new_ref, new_commit = release_ref(root, after)
    # Historical learning tags can still be compared explicitly with plain git.
    for tag, commit in [(old, old_commit), (new, new_commit)]:
        if validate(lambda p: git(root, 'show', commit + ':' + p)) != tag[1:]:
            raise ValueError('tag does not match its source version')
    changes = git(root, 'diff', '--stat', old_commit, new_commit, '--').decode()
    commits = git(root, 'log', '--oneline', old_commit + '..' + new_commit, '--').decode()
    return f'{old} ({old_commit}) -> {new} ({new_commit})\n\nCommits:\n{commits}\nFiles:\n{changes}'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    c = commands.add_parser('check', help='verify synchronized versions and changelog')
    c.add_argument('--release', action='store_true', help='also require clean HEAD at its version tag')
    a = commands.add_parser('archive', help='export exact tagged source plus frozen build identity')
    a.add_argument('version')
    a.add_argument('output', type=Path)
    c = commands.add_parser('compare', help='show commits and file changes between releases')
    c.add_argument('before')
    c.add_argument('after')
    args = parser.parse_args()
    try:
        if args.command == 'check':
            print(check(ROOT, args.release))
        elif args.command == 'archive':
            print(json.dumps(archive(ROOT, args.version, args.output)))
        else:
            print(compare(ROOT, args.before, args.after))
    except (ValueError, OSError, KeyError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'release: {error}\n')


if __name__ == '__main__':
    main()
