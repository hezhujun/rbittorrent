import { execFileSync } from 'node:child_process';
import { appendFileSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { readBuildVersion } from './build-version';

let root: string;
beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), 'rb-web-version-'));
  writeFileSync(join(root, 'VERSION'), '0.2.0\n');
  mkdirSync(join(root, 'web'));
  writeFileSync(join(root, 'web/package.json'), JSON.stringify({ version: '0.2.0' }));
});
afterEach(() => { vi.unstubAllEnvs(); rmSync(root, { recursive: true, force: true }); });

function git(...args: string[]) {
  const env: NodeJS.ProcessEnv = { ...process.env };
  for (const key of Object.keys(env)) {
    if (key.startsWith('GIT_')) delete env[key];
  }
  return execFileSync('git', ['-C', root, '-c', 'user.name=Version test', '-c', 'user.email=version@example.invalid', '-c', 'commit.gpgsign=false', '-c', 'core.hooksPath=/dev/null', ...args], {
    encoding: 'utf8', env, stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}
function initializeGit() {
  git('init');
  writeFileSync(join(root, '.gitignore'), '.release.json\n');
  git('add', 'VERSION', '.gitignore', 'web/package.json');
  git('commit', '-m', 'test identity');
  return git('rev-parse', 'HEAD');
}
function release(metadata: unknown) {
  writeFileSync(join(root, '.release.json'), JSON.stringify(metadata));
}

it('keeps both source identity fields unknown for an unannotated source copy', () => {
  expect(readBuildVersion(root)).toEqual({ version: '0.2.0', commit: null, dirty: null });
});

it('reads an archive identity while VERSION remains authoritative', () => {
  release({ version: '0.2.0', commit: 'a'.repeat(40), dirty: false });
  expect(readBuildVersion(root)).toEqual({ version: '0.2.0', commit: 'a'.repeat(40), dirty: false });
  release({ version: '0.2.0', commit: null, dirty: null });
  expect(readBuildVersion(root)).toEqual({ version: '0.2.0', commit: null, dirty: null });
});

it.each([
  { version: '0.1.0', commit: 'a'.repeat(40), dirty: false },
  { version: '0.2.0', commit: 'short', dirty: false },
  { version: '0.2.0', commit: null, dirty: 'false' },
  { version: '0.2.0', commit: null },
  { version: '0.2.0', commit: null, dirty: null, unexpected: true },
])('rejects malformed or mismatched archive identity: %j', (metadata) => {
  release(metadata);
  expect(() => readBuildVersion(root)).toThrow('.release.json');
});

it('rejects an invalid VERSION rather than substituting a package version', () => {
  writeFileSync(join(root, 'VERSION'), 'development\n');
  expect(() => readBuildVersion(root)).toThrow('VERSION');
});

it('uses this repository HEAD and detects tracked and untracked work', () => {
  const commit = initializeGit();
  release({ version: '0.2.0', commit: 'b'.repeat(40), dirty: true });
  expect(readBuildVersion(root)).toEqual({ version: '0.2.0', commit, dirty: false });
  appendFileSync(join(root, '.gitignore'), 'another-ignored-file\n');
  expect(readBuildVersion(root).dirty).toBe(true);
  git('checkout', '--', '.gitignore');
  writeFileSync(join(root, 'untracked.txt'), 'untracked work');
  expect(readBuildVersion(root).dirty).toBe(true);
});

it('ignores inherited Git redirection instead of reading another index or repository', () => {
  const commit = initializeGit();
  vi.stubEnv('GIT_DIR', '/does/not/exist');
  vi.stubEnv('GIT_WORK_TREE', '/does/not/exist');
  vi.stubEnv('GIT_INDEX_FILE', '/does/not/exist');
  vi.stubEnv('GIT_CONFIG_COUNT', '1');
  vi.stubEnv('GIT_CONFIG_KEY_0', 'core.worktree');
  vi.stubEnv('GIT_CONFIG_VALUE_0', '/does/not/exist');
  expect(readBuildVersion(root)).toEqual({ version: '0.2.0', commit, dirty: false });
});

it('does not infer source identity from an enclosing unrelated Git repository', () => {
  initializeGit();
  const copy = join(root, 'export');
  mkdirSync(copy);
  writeFileSync(join(copy, 'VERSION'), '0.2.0\n');
  mkdirSync(join(copy, 'web'));
  writeFileSync(join(copy, 'web/package.json'), JSON.stringify({ version: '0.2.0' }));
  expect(readBuildVersion(copy)).toEqual({ version: '0.2.0', commit: null, dirty: null });
  writeFileSync(join(copy, '.release.json'), JSON.stringify({ version: '0.2.0', commit: 'c'.repeat(40), dirty: true }));
  expect(readBuildVersion(copy)).toEqual({ version: '0.2.0', commit: 'c'.repeat(40), dirty: true });
});

it('rejects a package version which diverges from the root VERSION', () => {
  writeFileSync(join(root, 'web/package.json'), JSON.stringify({ version: '0.1.0' }));
  expect(() => readBuildVersion(root)).toThrow('web/package.json version must match VERSION');
});

it('never falls back to an archive receipt beside a broken local Git checkout', () => {
  writeFileSync(join(root, '.git'), 'gitdir: /does/not/exist');
  release({ version: '0.2.0', commit: 'd'.repeat(40), dirty: false });
  expect(readBuildVersion(root)).toEqual({ version: '0.2.0', commit: null, dirty: null });
});

it('treats a dangling Git marker as an unusable checkout rather than an archive', () => {
  symlinkSync(join(root, 'missing-git-directory'), join(root, '.git'));
  release({ version: '0.2.0', commit: 'e'.repeat(40), dirty: false });
  expect(readBuildVersion(root)).toEqual({ version: '0.2.0', commit: null, dirty: null });
});
