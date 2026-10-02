//! Deterministic production recovery pipeline tests. Gates never replace reads or hashes.
use super::*;
use crate::bencode::BencodeValue as B;
use crate::metainfo::{MetainfoDocument, calculate_v2_file_root, calculate_v2_piece_hash};
use sha1::{Digest as _, Sha1};
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Condvar, LazyLock, Mutex as StdMutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
    time::Duration,
};
use tokio::sync::{mpsc, watch};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    ReadStarted(usize),
    ReadFinished(usize),
    HashStarted(usize),
    HashFinished(usize),
}

struct Gate {
    released: StdMutex<bool>,
    changed: Condvar,
    asynchronous: watch::Sender<bool>,
}
impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            released: StdMutex::new(false),
            changed: Condvar::new(),
            asynchronous: watch::channel(false).0,
        })
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
        self.asynchronous.send_replace(true);
    }
    fn wait_sync(&self) {
        let guard = self.released.lock().unwrap();
        drop(
            self.changed
                .wait_while(guard, |released| !*released)
                .unwrap(),
        );
    }
    async fn wait_async(&self) {
        let mut receiver = self.asynchronous.subscribe();
        receiver.wait_for(|released| *released).await.unwrap();
    }
}
struct Release(Arc<Gate>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

pub(super) struct Hooks {
    events: mpsc::UnboundedSender<Event>,
    history: StdMutex<Vec<Event>>,
    read_gate: Option<(usize, bool, Arc<Gate>)>,
    hash_gate: Option<(usize, Arc<Gate>)>,
    live: AtomicUsize,
    peak: AtomicUsize,
    live_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
}
impl Hooks {
    fn event(&self, event: Event) {
        self.history.lock().unwrap().push(event);
        let _ = self.events.send(event);
    }
    pub(super) async fn read_started(&self, index: usize) {
        self.event(Event::ReadStarted(index));
        if let Some((expected, false, gate)) = &self.read_gate
            && *expected == index
        {
            gate.wait_async().await;
        }
    }
    pub(super) async fn read_finished(&self, index: usize) {
        self.event(Event::ReadFinished(index));
        if let Some((expected, true, gate)) = &self.read_gate
            && *expected == index
        {
            gate.wait_async().await;
        }
    }
    pub(super) fn hash_started(&self, index: usize) {
        self.event(Event::HashStarted(index));
        if let Some((expected, gate)) = &self.hash_gate
            && *expected == index
        {
            gate.wait_sync();
        }
    }
    pub(super) fn hash_finished(&self, index: usize) {
        self.event(Event::HashFinished(index));
    }
    pub(super) fn buffer_created(self: &Arc<Self>, length: usize) -> BufferLease {
        let live = self.live.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(live, Ordering::SeqCst);
        let bytes = self.live_bytes.fetch_add(length, Ordering::SeqCst) + length;
        self.peak_bytes.fetch_max(bytes, Ordering::SeqCst);
        BufferLease(self.clone(), length)
    }
}
pub(super) struct BufferLease(Arc<Hooks>, usize);
impl Drop for BufferLease {
    fn drop(&mut self) {
        assert!(self.0.live.fetch_sub(1, Ordering::SeqCst) > 0);
        assert!(self.0.live_bytes.fetch_sub(self.1, Ordering::SeqCst) >= self.1);
    }
}
static HOOKS: LazyLock<StdMutex<HashMap<PathBuf, Weak<Hooks>>>> = LazyLock::new(Default::default);
pub(super) fn hooks_for(root: &Path) -> Option<Arc<Hooks>> {
    HOOKS.lock().unwrap().get(root).and_then(Weak::upgrade)
}
struct Installed {
    root: PathBuf,
    hooks: Arc<Hooks>,
    events: mpsc::UnboundedReceiver<Event>,
    releases: Vec<Release>,
}
impl Installed {
    fn new(root: &Path, read_gate: Option<(usize, bool)>, hash_gate: Option<usize>) -> Self {
        let (events, receiver) = mpsc::unbounded_channel();
        let mut releases = Vec::new();
        let mut gate = || {
            let value = Gate::new();
            releases.push(Release(value.clone()));
            value
        };
        let hooks = Arc::new(Hooks {
            events,
            history: StdMutex::new(Vec::new()),
            read_gate: read_gate.map(|(index, after)| (index, after, gate())),
            hash_gate: hash_gate.map(|index| (index, gate())),
            live: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            live_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
        });
        assert!(
            HOOKS
                .lock()
                .unwrap()
                .insert(root.to_owned(), Arc::downgrade(&hooks))
                .is_none()
        );
        Self {
            root: root.to_owned(),
            hooks,
            events: receiver,
            releases,
        }
    }
    fn release_read(&self) {
        self.hooks.read_gate.as_ref().unwrap().2.release();
    }
    fn release_hash(&self) {
        self.hooks.hash_gate.as_ref().unwrap().1.release();
    }
    fn assert_drained(&self, peak: usize) {
        assert_eq!(self.hooks.live_bytes.load(Ordering::SeqCst), 0);
        assert!(
            self.hooks.peak_bytes.load(Ordering::SeqCst) <= 4 * 1024 * 1024,
            "pipeline total buffer bytes must remain at or below 4 MiB"
        );
        assert_eq!(
            self.hooks.live.load(Ordering::SeqCst),
            0,
            "no buffer owner may outlive recovery"
        );
        assert!(
            self.hooks.peak.load(Ordering::SeqCst) <= peak,
            "bounded real payload allocation ownership"
        );
    }
}
impl Drop for Installed {
    fn drop(&mut self) {
        // Unblock worker threads even when an assertion panics.
        for release in &self.releases {
            release.0.release();
        }
        HOOKS.lock().unwrap().remove(&self.root);
    }
}

type ScanResult = Result<(), (Option<std::io::ErrorKind>, String)>;
fn scan_error(error: Box<dyn std::error::Error>) -> (Option<std::io::ErrorKind>, String) {
    (
        error
            .downcast_ref::<std::io::Error>()
            .map(std::io::Error::kind),
        error.to_string(),
    )
}
async fn observe<F: Future<Output = ScanResult>>(
    scan: &mut Pin<Box<F>>,
    installed: &mut Installed,
    expected: &[Event],
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if expected.iter().all(|event| installed.hooks.history.lock().unwrap().contains(event)) { return; }
            tokio::select! {
                result = scan.as_mut() => panic!("recovery finished before required overlap/gate: {result:?}"),
                event = installed.events.recv() => { event.expect("hook remains alive"); }
            }
        }
    }).await.expect("deterministic gate progress (not a throughput assertion)");
}

// The wire document is parsed as real v1, hybrid, or v2. Each two-file fixture
// has a partial first-file boundary: v1 crosses it; hybrid adds virtual padding.
fn document(kind: &str, piece: usize) -> (MetainfoDocument, Vec<Vec<u8>>) {
    let files = vec![vec![0x53; piece * 2 + 123], vec![0xa7; piece * 2 - 123]];
    let string = |bytes: &[u8]| B::String(bytes.to_vec());
    let mut info = BTreeMap::from([
        (b"name".to_vec(), string(b"bundle")),
        (b"piece length".to_vec(), B::Integer(piece as i64)),
        (b"private".to_vec(), B::Integer(1)),
    ]);
    let mut top = BTreeMap::from([(b"announce".to_vec(), string(b"http://127.0.0.1:9/unused"))]);
    if kind != "v2" {
        let mut entries = Vec::new();
        let mut logical = Vec::new();
        for (index, data) in files.iter().enumerate() {
            entries.push(B::Dict(BTreeMap::from([
                (b"length".to_vec(), B::Integer(data.len() as i64)),
                (
                    b"path".to_vec(),
                    B::List(vec![string(format!("file-{index}.bin").as_bytes())]),
                ),
            ])));
            logical.extend_from_slice(data);
            if kind == "hybrid" && index == 0 {
                let padding = piece - logical.len() % piece;
                entries.push(B::Dict(BTreeMap::from([
                    (b"attr".to_vec(), string(b"p")),
                    (b"length".to_vec(), B::Integer(padding as i64)),
                    (
                        b"path".to_vec(),
                        B::List(vec![string(b".pad"), string(b"alignment")]),
                    ),
                ])));
                logical.resize(logical.len() + padding, 0);
            }
        }
        info.insert(b"files".to_vec(), B::List(entries));
        info.insert(
            b"pieces".to_vec(),
            B::String(
                logical
                    .chunks(piece)
                    .flat_map(|chunk| Sha1::digest(chunk).to_vec())
                    .collect(),
            ),
        );
    }
    if kind != "v1" {
        let mut tree = BTreeMap::new();
        let mut layers = BTreeMap::new();
        for (index, data) in files.iter().enumerate() {
            let root = calculate_v2_file_root(data).unwrap();
            tree.insert(
                format!("file-{index}.bin").into_bytes(),
                B::Dict(BTreeMap::from([(
                    vec![],
                    B::Dict(BTreeMap::from([
                        (b"length".to_vec(), B::Integer(data.len() as i64)),
                        (b"pieces root".to_vec(), string(&root)),
                    ])),
                )])),
            );
            let layer = data
                .chunks(piece)
                .flat_map(|chunk| calculate_v2_piece_hash(chunk, piece as u64).unwrap())
                .collect();
            layers.insert(root.to_vec(), B::String(layer));
        }
        info.insert(b"meta version".to_vec(), B::Integer(2));
        info.insert(b"file tree".to_vec(), B::Dict(tree));
        top.insert(b"piece layers".to_vec(), B::Dict(layers));
    }
    top.insert(b"info".to_vec(), B::Dict(info));
    (
        MetainfoDocument::parse(&B::Dict(top).encode()).unwrap(),
        files,
    )
}

enum Owner {
    V1 {
        manager: Box<RuntimeDataManager>,
        requested: Box<FileItem>,
    },
    V2(Box<V2FileManager>),
}
struct Fixture {
    root: tempfile::TempDir,
    owner: Owner,
    payloads: Vec<PathBuf>,
    checkpoints: Vec<(PathBuf, Vec<u8>)>,
    pieces: usize,
}
impl Fixture {
    async fn new(kind: &str, piece: usize) -> Self {
        let root = tempfile::tempdir().unwrap();
        let (document, data) = document(kind, piece);
        let payload_root = if kind == "v2" {
            root.path().to_owned()
        } else {
            root.path().join("bundle")
        };
        tokio::fs::create_dir_all(&payload_root).await.unwrap();
        let payloads: Vec<_> = (0..2)
            .map(|i| payload_root.join(format!("file-{i}.bin")))
            .collect();
        for (path, bytes) in payloads.iter().zip(&data) {
            tokio::fs::write(path, bytes).await.unwrap();
        }
        let owner;
        let paths;
        let pieces;
        match document {
            MetainfoDocument::V1 { metainfo, .. }
            | MetainfoDocument::Hybrid {
                metainfo_v1: metainfo,
                ..
            } => {
                pieces = metainfo.info.pieces.len();
                let total = match &metainfo.info.file_info {
                    MetainfoFile::Directory(directory) => {
                        directory.files.iter().map(|f| f.length).sum()
                    }
                    _ => unreachable!(),
                };
                let mut file = tests::single_file_item(
                    root.path(),
                    "placeholder",
                    piece as i64,
                    metainfo.info.pieces.clone(),
                    total,
                );
                file.metainfo = metainfo;
                file.id = format!("pipeline-{kind}");
                file.finished_pieces.fill(true);
                file.verified_pieces.fill(true);
                file.downloaded = data.iter().map(|v| v.len() as u64).sum();
                file.uploaded = 19;
                file.refresh_selection_progress();
                let manifest = root.path().join(".rbittorrent/files.json");
                let mut manager = RuntimeDataManager::new(manifest.to_string_lossy().into_owned())
                    .with_split_checkpoints();
                manager.save_file_state_exact(&file).await.unwrap();
                manager.files.insert(file.id.clone(), file.clone());
                paths = vec![manifest, root.path().join("bundle.rbittorrent")];
                owner = Owner::V1 {
                    manager: Box::new(manager),
                    requested: Box::new(file),
                };
            }
            MetainfoDocument::V2 {
                metainfo,
                info_hash,
                ..
            } => {
                let mut file =
                    V2FileItem::new(metainfo.clone(), info_hash, root.path().to_owned()).unwrap();
                pieces = file.verified_pieces.len();
                file.finished_pieces.fill(true);
                file.verified_pieces.fill(true);
                file.downloaded = data.iter().map(|v| v.len() as u64).sum();
                file.uploaded = 19;
                file.left = 0;
                let mut manager = V2FileManager::new(file);
                let directory = root.path().join(".rbittorrent");
                manager.enable_persistence(&directory).await.unwrap();
                manager.persist_state_exact().await.unwrap();
                // Persisting the first checkpoint does not mark that manager as
                // restored. Load it through a fresh manager so every test scans a
                // managed payload and exercises the real cold-recovery path.
                let mut restored = V2FileManager::new(
                    V2FileItem::new(metainfo, info_hash, root.path().to_owned()).unwrap(),
                );
                restored.enable_persistence(&directory).await.unwrap();
                assert!(restored.restored_from_state);
                assert_eq!(restored.verified_pieces, vec![true; pieces]);
                paths = vec![directory.join(format!("{}.v2.json", hex::encode(info_hash)))];
                owner = Owner::V2(Box::new(restored));
            }
        }
        let mut checkpoints = Vec::new();
        for path in paths {
            let bytes = tokio::fs::read(&path).await.unwrap();
            checkpoints.push((path, bytes));
        }
        Self {
            root,
            owner,
            payloads,
            checkpoints,
            pieces,
        }
    }
    async fn scan(&mut self, shutdown: Option<&watch::Receiver<bool>>) -> ScanResult {
        match &mut self.owner {
            Owner::V1 { manager, requested } => manager
                .add_file_with_shutdown((**requested).clone(), shutdown)
                .await
                .map_err(scan_error),
            Owner::V2(manager) => manager
                .resume_from_disk_with_shutdown(shutdown)
                .await
                .map_err(scan_error),
        }
    }
    fn bits(&self) -> Vec<bool> {
        match &self.owner {
            Owner::V1 { manager, requested } => {
                manager.files[&requested.id].verified_pieces.clone()
            }
            Owner::V2(manager) => manager.file().verified_pieces.clone(),
        }
    }
    fn unselect_first(&mut self) {
        match &mut self.owner {
            Owner::V1 { manager, requested } => {
                requested.selected_pieces[0] = false;
                manager
                    .files
                    .get_mut(&requested.id)
                    .unwrap()
                    .selected_pieces[0] = false;
            }
            Owner::V2(manager) => manager.selected_pieces[0] = false,
        }
    }
    async fn assert_persisted(&self, expected: &[bool]) {
        match &self.owner {
            Owner::V1 { manager, requested } => {
                let mut cold =
                    RuntimeDataManager::new(self.checkpoints[0].0.to_string_lossy().into_owned())
                        .with_split_checkpoints();
                cold.load_data().await.unwrap();
                assert_eq!(cold.files[&requested.id].verified_pieces, expected);
                assert_eq!(
                    manager
                        .read_file_state(&self.checkpoints[1].0)
                        .await
                        .unwrap()
                        .verified_pieces,
                    expected
                );
            }
            Owner::V2(_) => {
                let state: V2ResumeState =
                    serde_json::from_slice(&tokio::fs::read(&self.checkpoints[0].0).await.unwrap())
                        .unwrap();
                assert_eq!(state.verified_pieces, expected);
            }
        }
    }
}
async fn unchanged(checkpoints: &[(PathBuf, Vec<u8>)]) {
    for (path, before) in checkpoints {
        assert_eq!(
            &tokio::fs::read(path).await.unwrap(),
            before,
            "checkpoint must not precede complete scan/drain"
        );
    }
}

#[tokio::test]
async fn recovery_pipeline_real_reads_overlap_hash_with_two_owned_buffers_all_formats() {
    for piece in [16 * 1024, 2 * 1024 * 1024] {
        for kind in ["v1", "hybrid", "v2"] {
            let mut fixture = Fixture::new(kind, piece).await;
            let checkpoints = fixture.checkpoints.clone();
            let mut installed = Installed::new(fixture.root.path(), None, Some(0));
            {
                let mut scan = Box::pin(fixture.scan(None));
                observe(
                    &mut scan,
                    &mut installed,
                    &[Event::HashStarted(0), Event::ReadFinished(1)],
                )
                .await;
                assert!(
                    !installed
                        .hooks
                        .history
                        .lock()
                        .unwrap()
                        .contains(&Event::HashFinished(0))
                );
                assert_eq!(installed.hooks.live.load(Ordering::SeqCst), 2);
                assert_eq!(installed.hooks.live_bytes.load(Ordering::SeqCst), 2 * piece);
                unchanged(&checkpoints).await;
                installed.release_hash();
                scan.await.unwrap();
            }
            installed.assert_drained(2);
            assert_eq!(installed.hooks.peak.load(Ordering::SeqCst), 2);
            assert_eq!(installed.hooks.peak_bytes.load(Ordering::SeqCst), 2 * piece);
            assert_eq!(fixture.bits(), vec![true; fixture.pieces]);
            fixture.assert_persisted(&fixture.bits()).await;
            assert!(!fixture.root.path().join("bundle/.pad").exists());
        }
    }
}

#[tokio::test]
async fn recovery_pipeline_revalidates_unselected_claims_and_cross_file_padding() {
    for kind in ["v1", "hybrid", "v2"] {
        let mut fixture = Fixture::new(kind, 16 * 1024).await;
        fixture.unselect_first();
        let mut bytes = tokio::fs::read(&fixture.payloads[0]).await.unwrap();
        bytes[0] ^= 0xff;
        tokio::fs::write(&fixture.payloads[0], bytes).await.unwrap();
        let installed = Installed::new(fixture.root.path(), None, None);
        fixture.scan(None).await.unwrap();
        let mut expected = vec![true; fixture.pieces];
        expected[0] = false;
        assert_eq!(fixture.bits(), expected);
        fixture.assert_persisted(&expected).await;
        installed.assert_drained(2);
        assert!(
            installed
                .hooks
                .history
                .lock()
                .unwrap()
                .contains(&Event::HashFinished(0))
        );
        assert!(!fixture.root.path().join("bundle/.pad").exists());
    }
}

#[tokio::test]
async fn recovery_pipeline_missing_and_truncated_payloads_clear_claims_without_recreation() {
    for kind in ["v1", "hybrid", "v2"] {
        for missing in [true, false] {
            let mut fixture = Fixture::new(kind, 16 * 1024).await;
            if missing {
                tokio::fs::remove_file(&fixture.payloads[0]).await.unwrap();
            } else {
                let file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&fixture.payloads[0])
                    .await
                    .unwrap();
                file.set_len(1).await.unwrap();
            }
            let installed = Installed::new(fixture.root.path(), None, None);
            fixture.scan(None).await.unwrap();
            let mut expected = vec![true; fixture.pieces];
            expected[..3].fill(false);
            assert_eq!(fixture.bits(), expected);
            fixture.assert_persisted(&expected).await;
            installed.assert_drained(2);
            if missing {
                assert!(!fixture.payloads[0].exists());
            }
        }
    }
}

#[tokio::test]
async fn recovery_pipeline_cancel_waiting_for_hash_drains_worker_before_return() {
    for kind in ["v1", "hybrid", "v2"] {
        let mut fixture = Fixture::new(kind, 16 * 1024).await;
        let checkpoints = fixture.checkpoints.clone();
        let mut installed = Installed::new(fixture.root.path(), None, Some(0));
        let (stop, receiver) = watch::channel(false);
        {
            let mut scan = Box::pin(fixture.scan(Some(&receiver)));
            observe(
                &mut scan,
                &mut installed,
                &[Event::HashStarted(0), Event::ReadFinished(1)],
            )
            .await;
            stop.send(true).unwrap();
            assert!(matches!(futures_util::poll!(scan.as_mut()), Poll::Pending));
            unchanged(&checkpoints).await;
            installed.release_hash();
            let error = scan.await.unwrap_err();
            assert_eq!(error.0, Some(std::io::ErrorKind::Interrupted));
        }
        installed.assert_drained(2);
        unchanged(&checkpoints).await;
        assert_eq!(fixture.bits(), vec![true; fixture.pieces]);
        assert!(
            installed
                .hooks
                .history
                .lock()
                .unwrap()
                .contains(&Event::HashFinished(0))
        );
        assert!(
            !PAYLOAD_PATH_RESERVATIONS
                .lock()
                .await
                .keys()
                .any(|path| path.starts_with(fixture.root.path()))
        );
    }
}

#[tokio::test]
async fn recovery_pipeline_cancel_waiting_for_read_drains_both_owners() {
    for kind in ["v1", "hybrid", "v2"] {
        let mut fixture = Fixture::new(kind, 16 * 1024).await;
        let checkpoints = fixture.checkpoints.clone();
        let mut installed = Installed::new(fixture.root.path(), Some((1, true)), Some(0));
        let (stop, receiver) = watch::channel(false);
        {
            let mut scan = Box::pin(fixture.scan(Some(&receiver)));
            observe(
                &mut scan,
                &mut installed,
                &[Event::HashStarted(0), Event::ReadFinished(1)],
            )
            .await;
            stop.send(true).unwrap();
            installed.release_hash();
            observe(&mut scan, &mut installed, &[Event::HashFinished(0)]).await;
            assert!(matches!(futures_util::poll!(scan.as_mut()), Poll::Pending));
            unchanged(&checkpoints).await;
            installed.release_read();
            let error = scan.await.unwrap_err();
            assert_eq!(error.0, Some(std::io::ErrorKind::Interrupted));
        }
        installed.assert_drained(2);
        unchanged(&checkpoints).await;
        assert_eq!(fixture.bits(), vec![true; fixture.pieces]);
    }
}

#[tokio::test]
async fn recovery_pipeline_fatal_next_read_drains_started_hash_and_preserves_checkpoint() {
    for kind in ["v1", "hybrid", "v2"] {
        let mut fixture = Fixture::new(kind, 16 * 1024).await;
        let checkpoints = fixture.checkpoints.clone();
        let path = fixture.payloads[0].clone();
        let mut installed = Installed::new(fixture.root.path(), Some((1, false)), Some(0));
        {
            let mut scan = Box::pin(fixture.scan(None));
            observe(
                &mut scan,
                &mut installed,
                &[Event::HashStarted(0), Event::ReadStarted(1)],
            )
            .await;
            // Validation and piece 0 read already passed. A directory now causes a
            // real open/read failure for piece 1, not an injected error result.
            tokio::fs::remove_file(&path).await.unwrap();
            tokio::fs::create_dir(&path).await.unwrap();
            installed.release_read();
            observe(&mut scan, &mut installed, &[Event::ReadFinished(1)]).await;
            assert!(matches!(futures_util::poll!(scan.as_mut()), Poll::Pending));
            unchanged(&checkpoints).await;
            installed.release_hash();
            let error = scan.await.unwrap_err();
            assert_ne!(error.0, Some(std::io::ErrorKind::Interrupted));
        }
        installed.assert_drained(2);
        unchanged(&checkpoints).await;
        assert!(
            installed
                .hooks
                .history
                .lock()
                .unwrap()
                .contains(&Event::HashFinished(0))
        );
        assert_eq!(fixture.bits(), vec![true; fixture.pieces]);
    }
}

#[tokio::test]
async fn recovery_pipeline_large_piece_falls_back_without_prefetch_but_verifies_every_claim() {
    for kind in ["v1", "hybrid", "v2"] {
        let mut fixture = Fixture::new(kind, 4 * 1024 * 1024).await;
        let installed = Installed::new(fixture.root.path(), None, None);
        fixture.scan(None).await.unwrap();
        installed.assert_drained(1);
        assert_eq!(installed.hooks.peak.load(Ordering::SeqCst), 1);
        assert_eq!(
            installed.hooks.peak_bytes.load(Ordering::SeqCst),
            4 * 1024 * 1024
        );
        assert_eq!(fixture.bits(), vec![true; fixture.pieces]);
        fixture.assert_persisted(&fixture.bits()).await;
        let history = installed.hooks.history.lock().unwrap();
        for index in 0..fixture.pieces - 1 {
            let finished = history
                .iter()
                .position(|e| *e == Event::HashFinished(index))
                .unwrap();
            let next = history
                .iter()
                .position(|e| *e == Event::ReadStarted(index + 1))
                .unwrap();
            assert!(
                finished < next,
                "large-piece fallback must not prefetch another buffer"
            );
        }
    }
}
