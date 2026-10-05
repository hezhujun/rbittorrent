#[path = "../build_support/version.rs"]
mod version;

use std::path::Path;
use std::process::Command;
use version::read_identity;

fn git(root: &Path, args: &[&str]) -> String {
    let mut command = Command::new("git");
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    let output = command
        .current_dir(root)
        .args([
            "-c",
            "user.name=Version Test",
            "-c",
            "user.email=version@example.invalid",
            "-c",
            "commit.gpgsign=false",
        ])
        .arg("-c")
        .arg(format!(
            "core.hooksPath={}",
            root.join(".git/no-version-test-hooks").display()
        ))
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}
fn repository(root: &Path) {
    git(root, &["init", "-q"]);
    std::fs::write(root.join(".gitignore"), "/target\n/.release.json\n").unwrap();
    std::fs::write(root.join("source"), "first\n").unwrap();
    git(root, &["add", "."]);
    git(root, &["commit", "-qm", "initial"]);
}
fn archive(root: &Path, value: serde_json::Value) {
    std::fs::write(
        root.join(".release.json"),
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap();
}

#[test]
fn git_tracks_commits_staged_edits_and_untracked_but_not_ignored_outputs() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    repository(root);
    let clean = read_identity(root, "0.2.0").unwrap();
    assert_eq!(clean.commit, Some(git(root, &["rev-parse", "HEAD"])));
    assert_eq!(clean.dirty, Some(false));
    std::fs::create_dir(root.join("target")).unwrap();
    std::fs::write(root.join("target/output"), "ignored").unwrap();
    assert_eq!(read_identity(root, "0.2.0").unwrap(), clean);
    std::fs::write(root.join("untracked"), "new").unwrap();
    assert_eq!(read_identity(root, "0.2.0").unwrap().dirty, Some(true));
    git(root, &["add", "untracked"]);
    assert_eq!(read_identity(root, "0.2.0").unwrap().dirty, Some(true));
    git(root, &["commit", "-qm", "second"]);
    let next = read_identity(root, "0.2.0").unwrap();
    assert_ne!(next.commit, clean.commit);
    assert_eq!(next.dirty, Some(false));
    std::fs::write(root.join("source"), "changed").unwrap();
    assert_eq!(read_identity(root, "0.2.0").unwrap().dirty, Some(true));
}

#[test]
fn archive_inside_parent_checkout_does_not_inherit_parent_identity() {
    let directory = tempfile::tempdir().unwrap();
    repository(directory.path());
    let root = directory.path().join("unpacked");
    std::fs::create_dir(&root).unwrap();
    let unknown = read_identity(&root, "0.2.0").unwrap();
    assert_eq!((unknown.commit, unknown.dirty), (None, None));
    let commit = "a".repeat(40);
    archive(
        &root,
        serde_json::json!({"version":"0.2.0","commit":commit,"dirty":true}),
    );
    let identity = read_identity(&root, "0.2.0").unwrap();
    assert_eq!(identity.commit, Some(commit));
    assert_eq!(identity.dirty, Some(true));
}

#[test]
fn invalid_or_mismatched_archive_identity_is_rejected() {
    let directory = tempfile::tempdir().unwrap();
    for value in [
        serde_json::json!({"version":"0.1.0","commit":null,"dirty":null}),
        serde_json::json!({"version":"0.2.0","commit":"short","dirty":false}),
        serde_json::json!({"version":"0.2.0","commit":null,"dirty":"false"}),
        serde_json::json!({"version":"0.2.0","commit":null}),
    ] {
        archive(directory.path(), value);
        assert!(read_identity(directory.path(), "0.2.0").is_err());
    }
    archive(
        directory.path(),
        serde_json::json!({"version":"0.2.0","commit":null,"dirty":null}),
    );
    let unknown = read_identity(directory.path(), "0.2.0").unwrap();
    assert_eq!((unknown.commit, unknown.dirty), (None, None));
}

#[test]
fn broken_git_checkout_does_not_reuse_stale_archive_identity() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join(".git"), "gitdir: missing\n").unwrap();
    archive(
        directory.path(),
        serde_json::json!({"version":"0.2.0","commit":"b".repeat(40),"dirty":false}),
    );
    let unknown = read_identity(directory.path(), "0.2.0").unwrap();
    assert_eq!((unknown.commit, unknown.dirty), (None, None));
}

#[test]
fn linked_worktree_uses_own_head_and_watches_shared_branch_ref() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("repo");
    let linked = directory.path().join("linked");
    std::fs::create_dir(&root).unwrap();
    repository(&root);
    git(
        &root,
        &["worktree", "add", "-qb", "linked", linked.to_str().unwrap()],
    );
    let identity = read_identity(&linked, "0.2.0").unwrap();
    assert_eq!(identity.commit, Some(git(&root, &["rev-parse", "HEAD"])));
    assert_eq!(identity.dirty, Some(false));
    let watches = version::git_watch_paths(&linked);
    for name in ["HEAD", "index", "packed-refs", "refs/heads/linked"] {
        assert!(watches.contains(&linked.join(git(&linked, &["rev-parse", "--git-path", name]))));
    }
}
