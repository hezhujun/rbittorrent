//! Build-time source identity. Shared with isolated Git/archive regression tests.
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

#[derive(Debug, PartialEq, Eq)]
pub struct Identity {
    pub version: String,
    pub commit: Option<String>,
    pub dirty: Option<bool>,
}

fn git(root: &Path, args: &[&str]) -> Option<Output> {
    let mut command = Command::new("git");
    command.current_dir(root);
    // Do not allow a caller's Git environment to select a different repository,
    // index, worktree or configuration. Identity reads must not refresh the index.
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    command
        .env("GIT_OPTIONAL_LOCKS", "0")
        .args(["-c", "diff.autoRefreshIndex=false"])
        .args(args)
        .output()
        .ok()
        .filter(|output| output.status.success())
}

fn git_text(root: &Path, args: &[&str]) -> Option<String> {
    String::from_utf8(git(root, args)?.stdout)
        .ok()
        .map(|text| text.trim().to_owned())
}

fn valid_commit(commit: &str) -> bool {
    commit.len() == 40 && commit.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub fn has_git_marker(root: &Path) -> bool {
    // Checking the marker first prevents Git from discovering a parent checkout
    // when Cargo builds an unpacked release inside an unrelated repository.
    std::fs::symlink_metadata(root.join(".git")).is_ok()
}

fn own_git_root(root: &Path) -> bool {
    has_git_marker(root)
        && git_text(root, &["rev-parse", "--show-toplevel"])
            .and_then(|path| std::fs::canonicalize(path).ok())
            .zip(std::fs::canonicalize(root).ok())
            .is_some_and(|(actual, expected)| actual == expected)
}

pub fn read_identity(root: &Path, version: &str) -> Result<Identity, String> {
    let mut identity = Identity {
        version: version.to_owned(),
        commit: None,
        dirty: None,
    };
    if has_git_marker(root) {
        // A broken/unavailable checkout is unknown; stale release metadata must
        // not replace an existing checkout's identity.
        if own_git_root(root) {
            let commit = git_text(root, &["rev-parse", "--verify", "HEAD"])
                .filter(|commit| valid_commit(commit));
            let status = git(
                root,
                &[
                    "status",
                    "--porcelain=v1",
                    "-z",
                    "--untracked-files=all",
                    "--ignore-submodules=none",
                ],
            );
            let after = git_text(root, &["rev-parse", "--verify", "HEAD"]);
            if commit.is_some() && commit == after {
                identity.commit = commit;
                identity.dirty = status.map(|status| !status.stdout.is_empty());
            }
        }
        return Ok(identity);
    }
    let path = root.join(".release.json");
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(identity),
        Err(error) => return Err(format!("cannot read .release.json: {error}")),
    };
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|error| format!("invalid .release.json: {error}"))?;
    let object = metadata
        .as_object()
        .ok_or(".release.json must be an object")?;
    if object.len() != 3 || object.get("version").and_then(|v| v.as_str()) != Some(version) {
        return Err(".release.json must contain version/commit/dirty and match VERSION".into());
    }
    identity.commit = match object.get("commit") {
        Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(commit)) if valid_commit(commit) => Some(commit.clone()),
        _ => return Err(".release.json commit must be full 40-hex or null".into()),
    };
    identity.dirty = match object.get("dirty") {
        Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::Bool(dirty)) => Some(*dirty),
        _ => return Err(".release.json dirty must be boolean or null".into()),
    };
    Ok(identity)
}

pub fn git_watch_paths(root: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if root.join(".git").is_file() {
        paths.push(root.join(".git"));
    }
    if !own_git_root(root) {
        return paths;
    }
    for name in ["HEAD", "index", "packed-refs"] {
        if let Some(path) = git_text(root, &["rev-parse", "--git-path", name]) {
            paths.push(root.join(path));
        }
    }
    if let Some(reference) = git_text(root, &["symbolic-ref", "-q", "HEAD"])
        && let Some(path) = git_text(root, &["rev-parse", "--git-path", &reference])
    {
        paths.push(root.join(path));
    }
    paths
}
