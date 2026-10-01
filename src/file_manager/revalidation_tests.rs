use super::*;
use std::sync::LazyLock;
use tokio::sync::{oneshot, watch};

type ReadGate = (oneshot::Sender<()>, oneshot::Receiver<()>);
static READ_GATES: LazyLock<tokio::sync::Mutex<HashMap<PathBuf, ReadGate>>> =
    LazyLock::new(Default::default);

pub(super) async fn after_piece_read(directory: &Path, index: usize) {
    if index != 0 {
        return;
    }
    let gate = READ_GATES.lock().await.remove(directory);
    if let Some((entered, release)) = gate {
        let _ = entered.send(());
        let _ = release.await;
    }
}

async fn pause_first_read(directory: &Path) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (entered, observed) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    assert!(
        READ_GATES
            .lock()
            .await
            .insert(directory.to_owned(), (entered, wait))
            .is_none()
    );
    (observed, release)
}

#[tokio::test]
async fn v1_cancel_after_real_read_retains_old_checkpoint_and_releases_reservation_lock() {
    use sha1::{Digest, Sha1};
    let root = tempfile::tempdir().unwrap();
    let mut file = tests::single_file_item(
        root.path(),
        "payload.bin",
        4,
        vec![Sha1::digest(b"good").into(); 2],
        8,
    );
    file.finished_pieces = vec![true; 2];
    file.verified_pieces = vec![true; 2];
    file.downloaded = 8;
    file.refresh_selection_progress();
    tokio::fs::write(root.path().join("payload.bin"), b"bad!good")
        .await
        .unwrap();
    let path = root.path().join(".rbittorrent/files.json");
    let mut manager = RuntimeDataManager::new(path.to_string_lossy().into_owned());
    manager.save_file_state_exact(&file).await.unwrap();
    manager.files.insert(file.id.clone(), file.clone());
    let before = tokio::fs::read(&path).await.unwrap();
    let (observed, release) = pause_first_read(root.path()).await;
    let (stop, cancelled) = watch::channel(false);
    let verification = async {
        manager
            .add_file_with_shutdown(file.clone(), Some(&cancelled))
            .await
            .map_err(|error| error.downcast::<std::io::Error>().unwrap().kind())
    };
    let cancellation = async {
        tokio::time::timeout(std::time::Duration::from_secs(2), observed)
            .await
            .unwrap()
            .unwrap();
        stop.send(true).unwrap();
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(verification, cancellation);
    assert_eq!(result, Err(std::io::ErrorKind::Interrupted));
    assert_eq!(tokio::fs::read(&path).await.unwrap(), before);
    assert_eq!(manager.files[&file.id].verified_pieces, vec![true; 2]);
    let reservations = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        PAYLOAD_PATH_RESERVATIONS.lock(),
    )
    .await
    .expect("cancelled scan releases lock");
    assert!(
        !reservations
            .keys()
            .any(|path| path.starts_with(root.path()))
    );
}

#[tokio::test]
async fn v2_inventory_is_read_only_and_cancelled_scan_keeps_checkpoint_and_releases_claims() {
    let root = tempfile::tempdir().unwrap();
    let piece = b"good";
    let metainfo = tests::single_v2_metainfo(&["payload.bin"], piece);
    let info_hash = [0x72; 32];
    let state_dir = root.path().join(".rbittorrent");
    tokio::fs::create_dir_all(&state_dir).await.unwrap();
    let state_path = state_dir.join(format!("{}.v2.json", hex::encode(info_hash)));
    let state = V2ResumeState {
        info_hash,
        total_size: 4,
        downloaded: 12,
        uploaded: 7,
        selected_pieces: vec![true],
        finished_pieces: vec![true],
        verified_pieces: vec![true],
    };
    let before = serde_json::to_vec(&state).unwrap();
    tokio::fs::write(&state_path, &before).await.unwrap();
    // No payload exists: loading inventory must not create or revalidate it.
    let mut manager =
        V2FileManager::new(V2FileItem::new(metainfo, info_hash, root.path().into()).unwrap());
    manager.load_inventory_state(&state_dir).await.unwrap();
    assert_eq!(manager.left, 0);
    assert_eq!(manager.downloaded, 12);
    assert_eq!(manager.uploaded, 7);
    assert_eq!(manager.verified_pieces, vec![true]);
    assert!(!root.path().join("payload.bin").exists());
    assert_eq!(tokio::fs::read(&state_path).await.unwrap(), before);
    assert!(
        !PAYLOAD_PATH_RESERVATIONS
            .lock()
            .await
            .keys()
            .any(|path| path.starts_with(root.path()))
    );
    tokio::fs::write(root.path().join("payload.bin"), b"bad!")
        .await
        .unwrap();
    let (observed, release) = pause_first_read(root.path()).await;
    let (stop, cancelled) = watch::channel(false);
    let verification = async {
        manager
            .resume_from_disk_with_shutdown(Some(&cancelled))
            .await
            .map_err(|error| error.downcast::<std::io::Error>().unwrap().kind())
    };
    let cancellation = async {
        tokio::time::timeout(std::time::Duration::from_secs(2), observed)
            .await
            .unwrap()
            .unwrap();
        stop.send(true).unwrap();
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(verification, cancellation);
    assert_eq!(result, Err(std::io::ErrorKind::Interrupted));
    assert_eq!(tokio::fs::read(&state_path).await.unwrap(), before);
    assert!(
        !PAYLOAD_PATH_RESERVATIONS
            .lock()
            .await
            .keys()
            .any(|path| path.starts_with(root.path()))
    );
    // The unchanged ordinary path still invalidates corrupt payload and retains counters.
    manager.resume_from_disk().await.unwrap();
    assert_eq!(manager.verified_pieces, vec![false]);
    assert_eq!(manager.left, 4);
    assert_eq!(manager.downloaded, 12);
}

#[tokio::test]
async fn missing_or_invalid_v2_inventory_is_an_error_without_creating_state() {
    let root = tempfile::tempdir().unwrap();
    let hash = [0x73; 32];
    let metainfo = tests::single_v2_metainfo(&["payload.bin"], b"good");
    let mut manager =
        V2FileManager::new(V2FileItem::new(metainfo, hash, root.path().into()).unwrap());
    let state_dir = root.path().join(".rbittorrent");
    assert!(manager.load_inventory_state(&state_dir).await.is_err());
    assert!(!state_dir.exists());
    tokio::fs::create_dir_all(&state_dir).await.unwrap();
    let path = state_dir.join(format!("{}.v2.json", hex::encode(hash)));
    tokio::fs::write(&path, b"{broken").await.unwrap();
    assert!(manager.load_inventory_state(&state_dir).await.is_err());
    assert_eq!(tokio::fs::read(path).await.unwrap(), b"{broken");
}

#[test]
fn closed_shutdown_sender_is_not_a_cancellation_request() {
    let (sender, receiver) = watch::channel(false);
    drop(sender);
    assert!(check_preparation_shutdown(Some(&receiver)).is_ok());
    let (_sender, cancelled) = watch::channel(true);
    assert_eq!(
        check_preparation_shutdown(Some(&cancelled))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::Interrupted
    );
}
