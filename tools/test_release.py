"""Release tests use disposable Git repositories, never the user's tags."""
import importlib.util
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('release', Path(__file__).with_name('release.py'))
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / 'repo'
        self.root.mkdir()
        self.git('init', '-q')
        self.git('config', 'user.email', 'fixture@example.invalid')
        self.git('config', 'user.name', 'Fixture')
        self.git('config', 'commit.gpgSign', 'false')
        self.git('config', 'tag.gpgSign', 'false')
        hooks = Path(self.temp.name) / 'empty-hooks'
        hooks.mkdir()
        self.git('config', 'core.hooksPath', str(hooks))
        self.write_version('0.2.0')
        self.git('add', '.')
        self.git('commit', '-qm', 'first')
        self.git('tag', '-a', 'v0.2.0', '-m', 'first release')

    def git(self, *args):
        return release.git(self.root, *args).decode().strip()

    def write_version(self, v):
        (self.root / 'web').mkdir(exist_ok=True)
        (self.root / 'VERSION').write_text(v + '\n')
        (self.root / 'Cargo.toml').write_text(f'[package]\nname="rbittorrent"\nversion="{v}"\n')
        (self.root / 'Cargo.lock').write_text(f'[[package]]\nname="rbittorrent"\nversion="{v}"\n')
        (self.root / 'web/package.json').write_text(json.dumps({'version': v}))
        (self.root / 'web/package-lock.json').write_text(json.dumps({'version': v, 'packages': {'': {'version': v}}}))
        (self.root / 'CHANGELOG.md').write_text(f'## {v} — fixture\n')

    def test_release_requires_clean_matching_tag(self):
        self.assertEqual(release.check(self.root, True), '0.2.0')
        (self.root / 'untracked').write_text('dirty')
        with self.assertRaisesRegex(ValueError, 'clean'):release.check(self.root, True)
        (self.root / 'untracked').unlink()
        self.git('commit', '--allow-empty', '-qm', 'next')
        with self.assertRaisesRegex(ValueError, 'HEAD'):release.check(self.root, True)

    def test_mismatched_package_or_changelog_rejected(self):
        (self.root / 'web/package.json').write_text('{"version":"0.1.0"}')
        with self.assertRaisesRegex(ValueError, 'agree'):release.check(self.root)
        self.write_version('0.2.0')
        (self.root / 'CHANGELOG.md').write_text('pending')
        with self.assertRaisesRegex(ValueError, 'entry'):release.check(self.root)

    def test_archive_binds_tag_not_dirty_worktree_and_includes_identity(self):
        commit = self.git('rev-parse', 'HEAD')
        self.write_version('0.9.0')
        (self.root / 'secret-untracked').write_text('never export')
        out = Path(self.temp.name) / 'release.tar.gz'
        release.archive(self.root, '0.2.0', out)
        with tarfile.open(out) as tar:
            self.assertEqual(tar.extractfile('rbittorrent-0.2.0/VERSION').read(), b'0.2.0\n')
            self.assertEqual(json.load(tar.extractfile('rbittorrent-0.2.0/.release.json')),
                             dict(version='0.2.0', commit=commit, dirty=False))
            self.assertFalse(any('secret-untracked' in x for x in tar.getnames()))
        with self.assertRaisesRegex(ValueError, 'overwrite'):release.archive(self.root, '0.2.0', out)
        receipt = json.loads(out.with_name(out.name + '.json').read_text())
        self.assertEqual(receipt['sha256'], release.hashlib.sha256(out.read_bytes()).hexdigest())

    def test_bad_tag_version_rejected_and_compare_uses_both_tags(self):
        self.git('tag', 'v0.3.0')
        with self.assertRaisesRegex(ValueError, 'disagree'):
            release.archive(self.root, '0.3.0', Path(self.temp.name) / 'bad.tar.gz')
        self.write_version('0.2.1')
        self.git('add', '.')
        self.git('commit', '-qm', 'second release')
        self.git('tag', 'v0.2.1')
        result = release.compare(self.root, '0.2.0', '0.2.1')
        self.assertIn('second release', result)
        self.assertIn('VERSION', result)

    def test_tag_move_after_resolution_cannot_change_exported_identity(self):
        original = self.git('rev-parse', 'HEAD')
        (self.root / 'other').write_text('new commit')
        self.git('add', '.')
        self.git('commit', '-qm', 'unreleased content')
        resolve = release.release_ref
        def moving_tag(root, value):
            resolved = resolve(root, value)
            self.git('tag', '-f', 'v0.2.0')
            return resolved
        out = Path(self.temp.name) / 'stable.tar.gz'
        with patch.object(release, 'release_ref', moving_tag):
            release.archive(self.root, '0.2.0', out)
        with tarfile.open(out) as tar:
            self.assertNotIn('rbittorrent-0.2.0/other', tar.getnames())
            self.assertEqual(json.load(tar.extractfile('rbittorrent-0.2.0/.release.json'))['commit'], original)

    def test_reserved_identity_file_rejected(self):
        (self.root / '.release.json').write_text('{}')
        self.git('add', '.')
        self.git('commit', '-qm', 'bad metadata')
        self.git('tag', '-f', 'v0.2.0')
        with self.assertRaisesRegex(ValueError, 'reserved'):
            release.archive(self.root, '0.2.0', Path(self.temp.name) / 'bad.tar.gz')

    def test_invalid_version_cannot_be_git_revision(self):
        for value in ['../main', '--all', 'v0.2.0', '01.2.3', '1.2', '1.2.3\n']:
            with self.assertRaises(ValueError):release.version(value)


if __name__ == '__main__':
    unittest.main()
