import { execFileSync } from 'node:child_process';
import { existsSync, lstatSync, readFileSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import type { BuildVersion } from '../app/lib/version';

const fullCommit = /^[0-9a-f]{40}$/i;
const versionNumber = /^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/;

// A dangling Git marker still identifies a checkout; do not replace an
// unreadable checkout identity with a possibly stale archive receipt.
function hasGitMarker(root: string): boolean {
  try { lstatSync(join(root, '.git')); return true; }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false;
    throw error;
  }
}

// Build/configuration code only. The route and client import the frozen define,
// never this module. Do not let a parent process redirect Git to another tree.
function repositoryIdentity(root: string): Pick<BuildVersion, 'commit' | 'dirty'> | null {
  if (!hasGitMarker(root)) return null;
  const env: NodeJS.ProcessEnv = { ...process.env };
  for (const key of Object.keys(env)) {
    if (key.startsWith('GIT_')) delete env[key];
  }
  env.GIT_OPTIONAL_LOCKS = '0';
  const git = (...args: string[]) => execFileSync('git', ['-C', root, ...args], {
    encoding: 'utf8', env, stdio: ['ignore', 'pipe', 'ignore'],
  }).trim();
  try {
    if (realpathSync(git('rev-parse', '--show-toplevel')) !== realpathSync(root)) return null;
    const commit = git('rev-parse', '--verify', 'HEAD');
    if (!fullCommit.test(commit)) return null;
    let dirty: boolean | null = null;
    try { dirty = git('status', '--porcelain=v1', '--untracked-files=all', '--ignore-submodules=none') !== ''; }
    catch { /* Commit may still be known when worktree status is unavailable. */ }
    if (git('rev-parse', '--verify', 'HEAD') !== commit) return null;
    return { commit: commit.toLowerCase(), dirty };
  } catch {
    return null;
  }
}

export function readBuildVersion(repositoryRoot: string): BuildVersion {
  const version = readFileSync(join(repositoryRoot, 'VERSION'), 'utf8').trim();
  if (!versionNumber.test(version)) throw new Error('VERSION must contain a semantic version');
  const packageMetadata: unknown = JSON.parse(readFileSync(join(repositoryRoot, 'web/package.json'), 'utf8'));
  if (typeof packageMetadata !== 'object' || packageMetadata === null
      || (packageMetadata as Record<string, unknown>).version !== version) {
    throw new Error('web/package.json version must match VERSION');
  }
  if (hasGitMarker(repositoryRoot)) {
    return { version, ...(repositoryIdentity(repositoryRoot) ?? { commit: null, dirty: null }) };
  }
  const releasePath = join(repositoryRoot, '.release.json');
  if (!existsSync(releasePath)) return { version, commit: null, dirty: null };
  const release: unknown = JSON.parse(readFileSync(releasePath, 'utf8'));
  if (typeof release !== 'object' || release === null || Array.isArray(release)) {
    throw new Error('.release.json must contain build identity');
  }
  const metadata = release as Record<string, unknown>;
  if (Object.keys(metadata).sort().join(',') !== 'commit,dirty,version'
      || metadata.version !== version
      || !(metadata.commit === null || (typeof metadata.commit === 'string' && fullCommit.test(metadata.commit)))
      || !(metadata.dirty === null || typeof metadata.dirty === 'boolean')) {
    throw new Error('.release.json must match VERSION and contain a full commit or null, and boolean dirty or null');
  }
  return { version, commit: typeof metadata.commit === 'string' ? metadata.commit.toLowerCase() : null, dirty: metadata.dirty as boolean | null };
}
