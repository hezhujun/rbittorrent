#!/usr/bin/env python3
"""Package explicitly selected UTF-8 evidence, never binaries or source trees.

package --manifest INPUT.json --output-directory NEW_DIR
verify --archive DIR/raw-runs.tar.gz --index DIR/raw-files.sha256.json

Manifest schema (no implicit paths):
{"raw_directories":[{"source":"/absolute/raw-run-dir","prefix":"runs/main"}],
 "files":[{"source":"/absolute/plan.json","member":"plans/plan.json"}]}
All files under each raw_directory must qualify; nothing is silently skipped.
Use canonical paths (macOS /private/tmp rather than the /tmp symlink).
Allowed suffixes: .log .json .jsonl .txt .md .py .sh .patch .diff .csv .toml.
Source-tree markers/components and links are forbidden even for explicit files.
Output directory must not exist. Failure retains incomplete output for inspection.
"""
import argparse
import gzip
import hashlib
import io
import json
import os
import re
from pathlib import Path, PurePosixPath
import stat
import sys
import tarfile

EXTENSIONS = {'.log', '.json', '.jsonl', '.txt', '.md', '.py', '.sh', '.patch', '.diff', '.csv', '.toml'}
FORBIDDEN = {'src', 'target', '.git', 'node_modules', 'payload', 'payloads', 'snapshot', 'snapshots', 'source', 'sources'}
MAX_FILE_BYTES = 256 * 1024 * 1024


def reject(message):
    raise ValueError(message)


def checked_member(value):
    if not isinstance(value, str) or not value or '\\' in value or '\x00' in value:
        reject('invalid member name')
    parts = value.split('/')
    if any(part in ('', '.', '..') for part in parts) or PurePosixPath(value).is_absolute():
        reject('unsafe member: ' + value)
    if any(part.lower() in FORBIDDEN for part in parts):
        reject('forbidden member component: ' + value)
    return value


def checked_path(value):
    if not isinstance(value, str) or not value.startswith('/') or '\x00' in value:
        reject('source must be an absolute path')
    if '..' in value.split('/'):
        reject('source path traversal')
    path = Path(value)
    current = Path(path.anchor)
    for part in path.parts[1:]:
        current /= part
        if stat.S_ISLNK(current.lstat().st_mode):
            reject('symlink source or ancestor: ' + str(current))
    return path


def source_policy(path):
    if any(part.lower() in FORBIDDEN for part in path.parts):
        reject('source/payload tree forbidden: ' + str(path))
    if path.suffix.lower() not in EXTENSIONS or path.name in ('Cargo.toml', 'pyproject.toml', 'package.json'):
        reject('not an allowed evidence text file: ' + str(path))


def read_text_file(path):
    checked_path(str(path))
    source_policy(path)
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_size > MAX_FILE_BYTES:
        reject('nonregular or oversized evidence: ' + str(path))
    fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
    with os.fdopen(fd, 'rb') as stream:
        opened = os.fstat(stream.fileno())
        if (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino):
            reject('source replaced while opening')
        data = stream.read(MAX_FILE_BYTES + 1)
        after = os.fstat(stream.fileno())
    identity = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
    if identity(before) != identity(after) or identity(after) != identity(path.lstat()):
        reject('source changed while reading: ' + str(path))
    if len(data) > MAX_FILE_BYTES or len(data) != before.st_size:
        reject('source size changed')
    text = data.decode('utf-8', errors='strict')
    # Validate a view only; the original bytes are hashed and archived unchanged.
    # Accept ANSI SGR color/style sequences, never OSC, cursor movement or other ESC.
    validated = re.sub(r'\x1b\[[0-9;:]*m', '', text)
    if any((ord(char) < 32 and char not in '\t\n\r') or 127 <= ord(char) <= 159
           for char in validated):
        reject('binary/control bytes in evidence: ' + str(path))
    return data


def expand(manifest):
    if not isinstance(manifest, dict) or set(manifest) != {'raw_directories', 'files'}:
        reject('manifest needs exactly raw_directories and files')
    entries = {}
    sources = set()
    def add(source, member):
        path = checked_path(source)
        member = checked_member(member)
        source_policy(path)
        if PurePosixPath(member).suffix.lower() not in EXTENSIONS:
            reject('disallowed archive member suffix: ' + member)
        if not stat.S_ISREG(path.lstat().st_mode):
            reject('not a regular file: ' + str(path))
        if member in entries or str(path) in sources:
            reject('duplicate source or archive member: ' + member)
        entries[member] = path
        sources.add(str(path))
    for item in manifest['raw_directories']:
        if set(item) != {'source', 'prefix'}:
            reject('invalid directory mapping')
        root = checked_path(item['source'])
        prefix = checked_member(item['prefix'])
        if not root.is_dir() or root == Path('/'):
            reject('invalid raw directory')
        count = 0
        def walk_error(error):
            raise error
        for base, dirs, files in os.walk(root, followlinks=False, onerror=walk_error):
            base = Path(base)
            if any((base / marker).exists() for marker in ('Cargo.toml', '.git', 'src', 'target', 'node_modules')):
                reject('source/build tree selected: ' + str(base))
            for name in dirs:
                directory = checked_path(str(base / name))
                if not stat.S_ISDIR(directory.lstat().st_mode) or name.lower() in FORBIDDEN:
                    reject('forbidden nested directory: ' + str(directory))
            for name in sorted(files):
                path = base / name
                add(str(path), prefix + '/' + path.relative_to(root).as_posix())
                count += 1
        if not count:
            reject('empty raw directory: ' + str(root))
    for item in manifest['files']:
        if set(item) != {'source', 'member'}:
            reject('invalid file mapping')
        add(item['source'], item['member'])
    if not entries:
        reject('empty evidence selection')
    return sorted(entries.items())


def verify(archive, index):
    checked_path(str(archive))
    checked_path(str(index))
    metadata = json.loads(index.read_text())
    if metadata.get('schema_version') != 1:
        reject('unknown index schema')
    expected = {}
    for entry in metadata['files']:
        name = checked_member(entry['member'])
        if name in expected:
            reject('duplicate index member')
        expected[name] = entry
    if not expected:
        reject('empty index')
    seen = set()
    with tarfile.open(archive, 'r:gz') as tar:
        for member in tar:
            name = checked_member(member.name)
            if name in seen or name not in expected or not member.isfile() or member.issparse():
                reject('extra/duplicate/nonregular tar member: ' + name)
            seen.add(name)
            entry = expected[name]
            if member.size != entry['bytes']:
                reject('tar size mismatch: ' + name)
            digest = hashlib.sha256()
            size = 0
            with tar.extractfile(member) as stream:
                while chunk := stream.read(1024 * 1024):
                    digest.update(chunk)
                    size += len(chunk)
            if size != entry['bytes'] or digest.hexdigest() != entry['sha256']:
                reject('tar content mismatch: ' + name)
        end_offset = tar.offset
    if seen != set(expected):
        reject('missing archive members: ' + repr(sorted(set(expected) - seen)))
    # Reject hidden members/concatenated archives beyond the first tar EOF,
    # and consume gzip to EOF to validate CRC/truncation. Only zero padding is legal.
    with gzip.open(archive, 'rb') as stream:
        stream.seek(end_offset)
        while chunk := stream.read(1024 * 1024):
            if any(chunk):
                reject('nonzero data after tar end')
    return {'verified_files': len(seen), 'verified_bytes': sum(e['bytes'] for e in expected.values())}


def package(manifest_path, output):
    manifest_bytes = read_text_file(checked_path(str(manifest_path)))
    entries = expand(json.loads(manifest_bytes))
    output = Path(output)
    if not output.is_absolute() or '..' in output.parts:
        reject('output must be absolute without traversal')
    checked_path(str(output.parent))
    # Never put an output inside an input tree; prevents accidental future capture.
    manifest = json.loads(manifest_bytes)
    for item in manifest['raw_directories']:
        if output.is_relative_to(Path(item['source'])):
            reject('output is inside an input directory')
    output.mkdir(mode=0o700, exist_ok=False)
    archive = output / 'raw-runs.tar.gz'
    index = output / 'raw-files.sha256.json'
    hashes = []
    with archive.open('xb') as raw:
        with gzip.GzipFile(filename='', fileobj=raw, mode='wb', mtime=0) as compressed:
            with tarfile.open(fileobj=compressed, mode='w', format=tarfile.USTAR_FORMAT) as tar:
                for member, path in entries:
                    data = read_text_file(path)
                    info = tarfile.TarInfo(member)
                    info.size = len(data)
                    info.mode = 0o600
                    tar.addfile(info, io.BytesIO(data))
                    hashes.append({'member': member, 'source': str(path), 'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest()})
    metadata = {'schema_version': 1, 'manifest_sha256': hashlib.sha256(manifest_bytes).hexdigest(), 'files': hashes}
    with index.open('x') as stream:
        json.dump(metadata, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    result = verify(archive, index)
    result.update(archive=str(archive), index=str(index))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='action', required=True)
    pack = sub.add_parser('package')
    pack.add_argument('--manifest', type=Path, required=True)
    pack.add_argument('--output-directory', type=Path, required=True)
    check = sub.add_parser('verify')
    check.add_argument('--archive', type=Path, required=True)
    check.add_argument('--index', type=Path, required=True)
    args = parser.parse_args()
    try:
        result = package(args.manifest, args.output_directory) if args.action == 'package' else verify(args.archive, args.index)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    except Exception as error:
        print(f'evidence packaging failed: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
