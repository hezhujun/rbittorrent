//! Recovery-only baseline: prepare and verification run in separate processes.
//! Only `run` is CPU/RSS sampled; elapsed_ns excludes fixture/source parsing.
#[path = "recovery_baseline/fixture.rs"]
mod fixture;
use fixture::{Fixture, Payload};
use rbittorrent::{
    file_manager::{FileDownloadStatus, FileItem, RuntimeDataManager, V2FileItem, V2FileManager},
    metainfo::{Metainfo, MetainfoDocument},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    path::{Component, Path, PathBuf},
    time::Instant,
};
use tokio::io::AsyncReadExt;
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt},
    util::SubscriberInitExt,
};
type AnyResult<T> = Result<T, Box<dyn Error>>;
const SCOPE: &str = "load_state_and_revalidate_with_required_persistence";

#[derive(Debug)]
struct Options {
    command: String,
    root: PathBuf,
    kind: String,
    layout: String,
    condition: String,
    mib: usize,
    piece_kib: usize,
    timing: bool,
}
impl Options {
    fn parse(args: impl Iterator<Item = String>) -> AnyResult<Self> {
        let mut args = args;
        let command = args.next().ok_or("expected prepare, run or verify")?;
        if !matches!(command.as_str(), "prepare" | "run" | "verify") {
            return Err("expected prepare, run or verify".into());
        }
        let mut value = Self {
            command,
            root: PathBuf::new(),
            kind: "v1".into(),
            layout: "single".into(),
            condition: "complete".into(),
            mib: 64,
            piece_kib: 256,
            timing: false,
        };
        let mut seen = std::collections::HashSet::new();
        while let Some(arg) = args.next() {
            if !seen.insert(arg.clone()) {
                return Err("duplicate argument".into());
            }
            let item = args.next().ok_or("option requires a value")?;
            match (value.command.as_str(), arg.as_str()) {
                (_, "--root") => value.root = item.into(),
                ("prepare", "--kind") => value.kind = item,
                ("prepare", "--layout") => value.layout = item,
                ("prepare", "--condition") => value.condition = item,
                ("prepare", "--mib") => value.mib = item.parse()?,
                ("prepare", "--piece-kib") => value.piece_kib = item.parse()?,
                ("run", "--timing") => {
                    value.timing = match item.as_str() {
                        "on" => true,
                        "off" => false,
                        _ => return Err("timing must be on or off".into()),
                    }
                }
                _ => return Err("unknown option for command".into()),
            }
        }
        if !value.root.is_absolute()
            || value
                .root
                .components()
                .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
        {
            return Err("root must be an absolute path without traversal".into());
        }
        validate_parameters(
            &value.kind,
            &value.layout,
            &value.condition,
            value.mib,
            value.piece_kib,
        )?;
        Ok(value)
    }
}
fn validate_parameters(
    kind: &str,
    layout: &str,
    condition: &str,
    mib: usize,
    piece_kib: usize,
) -> AnyResult<()> {
    if !matches!(kind, "v1" | "hybrid" | "v2")
        || !matches!(layout, "single" | "multi")
        || !matches!(condition, "complete" | "corrupt" | "missing")
    {
        return Err("invalid fixture format/layout/condition".into());
    }
    if !(1..=4096).contains(&mib)
        || !(16..=16384).contains(&piece_kib)
        || !piece_kib.is_power_of_two()
    {
        return Err("mib must be 1..4096; piece-kib a power of two in 16..16384".into());
    }
    Ok(())
}

struct TimingLayer(bool);
#[derive(Default)]
struct Visitor(serde_json::Map<String, Value>);
impl tracing::field::Visit for Visitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().into(), json!(format!("{value:?}")));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        self.0.insert(field.name().into(), json!(value));
    }
}
impl<S: tracing::Subscriber> Layer<S> for TimingLayer {
    fn enabled(&self, metadata: &tracing::Metadata<'_>, _: Context<'_, S>) -> bool {
        self.0 && metadata.target() == "rbittorrent::recovery_timing"
    }
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut visitor = Visitor::default();
        event.record(&mut visitor);
        eprintln!(
            "{}",
            json!({"target":event.metadata().target(),"level":event.metadata().level().as_str(),"fields":visitor.0})
        );
    }
}

#[tokio::main]
async fn main() {
    let result = async {
        let options = Options::parse(std::env::args().skip(1))?;
        if cfg!(debug_assertions) {
            return Err("performance baseline requires a release build".into());
        }
        tracing_subscriber::registry()
            .with(TimingLayer(options.command == "run" && options.timing))
            .init();
        let result = match options.command.as_str() {
            "prepare" => prepare(&options).await?,
            "run" => run(&options).await?,
            "verify" => verify(&options).await?,
            _ => unreachable!(),
        };
        println!("{result}");
        Ok::<(), Box<dyn Error>>(())
    }
    .await;
    if let Err(error) = result {
        eprintln!("recovery baseline failed: {error}");
        std::process::exit(1);
    }
}

fn summary(
    fixture: &Fixture,
    command: &str,
    elapsed: Option<u64>,
    actual: Option<&[bool]>,
    checkpoint: Option<&[bool]>,
) -> Value {
    json!({"schema_version":1,"command":command,"v1_file_view": match fixture.kind.as_str() { "v2" => None, "v1" if fixture.layout == "single" => Some("file"), _ => Some("directory") },"root":fixture.root,"kind":fixture.kind,"layout":fixture.layout,"condition":fixture.condition,"mib":fixture.mib,"piece_kib":fixture.piece_kib,"identity":fixture.identity,"source_sha256":fixture.source_sha256,"bytes":fixture.bytes,"payload_bytes":fixture.payload_bytes,"pieces":fixture.piece_lengths.len(),"expected_valid":fixture.expected_valid,"actual_valid":actual,"checkpoint_valid":checkpoint,"elapsed_ns":elapsed,"scope":SCOPE,"verification_passed":true})
}
fn create_root(root: &Path) -> AnyResult<PathBuf> {
    if std::fs::symlink_metadata(root).is_ok() {
        return Err("prepare root must not exist".into());
    }
    let parent = root.parent().ok_or("root has no parent")?.canonicalize()?;
    let name = root.file_name().ok_or("root has no name")?;
    let path = parent.join(name);
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&path)?;
    Ok(path.canonicalize()?)
}
fn state_path(root: &Path) -> PathBuf {
    root.join("download/.rbittorrent/files.json")
}
fn runtime(root: &Path) -> RuntimeDataManager {
    RuntimeDataManager::new(state_path(root).to_string_lossy().into_owned())
        .with_split_checkpoints()
}

async fn prepare(options: &Options) -> AnyResult<Value> {
    let root = create_root(&options.root)?;
    let bytes = options
        .mib
        .checked_mul(1024 * 1024)
        .ok_or("size overflow")?;
    let piece = options.piece_kib * 1024;
    let (encoded, mut files, piece_lengths) =
        fixture::build(&options.kind, &options.layout, bytes, piece)?;
    tokio::fs::create_dir(root.join("download")).await?;
    tokio::fs::write(root.join("source.torrent"), &encoded).await?;
    let document = MetainfoDocument::parse(&encoded)?;
    let mut fixture = Fixture {
        schema_version: 1,
        root: root.to_string_lossy().into_owned(),
        kind: options.kind.clone(),
        layout: options.layout.clone(),
        condition: options.condition.clone(),
        mib: options.mib,
        piece_kib: options.piece_kib,
        identity: document.identity().persistent_id(),
        source_sha256: fixture::digest(&encoded),
        bytes: piece_lengths.iter().sum(),
        payload_bytes: bytes as u64,
        expected_valid: vec![true; piece_lengths.len()],
        piece_lengths,
        payloads: Vec::new(),
    };
    for (index, data) in files.iter().enumerate() {
        let path = if options.kind == "v2" || (options.kind == "v1" && options.layout == "single") {
            format!("download/file-{index}.bin")
        } else {
            format!("download/bundle/file-{index}.bin")
        };
        let full = root.join(&path);
        tokio::fs::create_dir_all(full.parent().unwrap()).await?;
        tokio::fs::write(full, data).await?;
        fixture.payloads.push(Payload {
            relative_path: path,
            length: data.len() as u64,
            sha256: Some(fixture::digest(data)),
        });
    }
    // Claims are based on the independently verified original bytes. Mutation happens
    // only after real checkpoint APIs have durably written those claims.
    match document {
        MetainfoDocument::V1 { metainfo, .. }
        | MetainfoDocument::Hybrid {
            metainfo_v1: metainfo,
            ..
        } => {
            let file = fixture::v1_file(metainfo, &fixture, &root, true);
            runtime(&root).save_file_state(&file).await?;
        }
        MetainfoDocument::V2 {
            metainfo,
            info_hash,
            ..
        } => {
            let mut file = V2FileItem::new(metainfo, info_hash, root.join("download"))?;
            file.downloaded = fixture.payload_bytes;
            file.uploaded = 17;
            file.left = 0;
            file.status = FileDownloadStatus::Completed;
            file.finished_pieces.fill(true);
            file.verified_pieces.fill(true);
            let mut manager = V2FileManager::new(file);
            manager
                .enable_persistence(root.join("download/.rbittorrent"))
                .await?;
            manager.persist_state().await?;
        }
    }
    match options.condition.as_str() {
        "corrupt" => {
            files[0][0] ^= 0xff;
            tokio::fs::write(root.join(&fixture.payloads[0].relative_path), &files[0]).await?;
            fixture.payloads[0].sha256 = Some(fixture::digest(&files[0]));
            fixture.expected_valid[0] = false;
        }
        "missing" => {
            tokio::fs::remove_file(root.join(&fixture.payloads[0].relative_path)).await?;
            fixture.payloads[0].sha256 = None;
            for bit in fixture
                .expected_valid
                .iter_mut()
                .take(files[0].len().div_ceil(piece))
            {
                *bit = false;
            }
        }
        "complete" => {}
        _ => unreachable!(),
    }
    tokio::fs::write(
        root.join("fixture.json"),
        serde_json::to_vec_pretty(&fixture)?,
    )
    .await?;
    Ok(summary(
        &fixture,
        "prepare",
        None,
        None,
        Some(&vec![true; fixture.piece_lengths.len()]),
    ))
}

async fn load(root: &Path) -> AnyResult<(PathBuf, Fixture, MetainfoDocument)> {
    let metadata = tokio::fs::symlink_metadata(root).await?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err("root must be a real directory".into());
    }
    let root = root.canonicalize()?;
    reject_symlinks(&root)?;
    let fixture: Fixture =
        serde_json::from_slice(&tokio::fs::read(root.join("fixture.json")).await?)?;
    validate_parameters(
        &fixture.kind,
        &fixture.layout,
        &fixture.condition,
        fixture.mib,
        fixture.piece_kib,
    )?;
    if fixture.schema_version != 1
        || fixture.root != root.to_string_lossy()
        || fixture.payload_bytes != fixture.mib as u64 * 1024 * 1024
        || fixture.expected_valid.len() != fixture.piece_lengths.len()
        || fixture.piece_lengths.is_empty()
        || fixture.piece_lengths.len() > 524288
        || fixture.bytes != fixture.piece_lengths.iter().sum::<u64>()
    {
        return Err("fixture identity/geometry mismatch".into());
    }
    let count = if fixture.layout == "single" { 1 } else { 2 };
    if fixture.payloads.len() != count {
        return Err("fixture file count mismatch".into());
    }
    for (index, payload) in fixture.payloads.iter().enumerate() {
        let expected =
            if fixture.kind == "v2" || (fixture.kind == "v1" && fixture.layout == "single") {
                format!("download/file-{index}.bin")
            } else {
                format!("download/bundle/file-{index}.bin")
            };
        if payload.relative_path != expected {
            return Err("fixture path is not an expected relative payload path".into());
        }
    }
    let source = tokio::fs::read(root.join("source.torrent")).await?;
    if fixture::digest(&source) != fixture.source_sha256 {
        return Err("source metainfo hash changed".into());
    }
    let document = MetainfoDocument::parse(&source)?;
    if document.identity().persistent_id() != fixture.identity {
        return Err("torrent identity changed".into());
    }
    validate_geometry(&fixture, &document)?;
    Ok((root, fixture, document))
}
fn validate_geometry(fixture: &Fixture, document: &MetainfoDocument) -> AnyResult<()> {
    use rbittorrent::metainfo::MetainfoFile;
    let expected_lengths = if fixture.layout == "single" {
        vec![fixture.payload_bytes]
    } else {
        vec![
            fixture.payload_bytes / 2 + 123,
            fixture.payload_bytes - (fixture.payload_bytes / 2 + 123),
        ]
    };
    if fixture
        .payloads
        .iter()
        .map(|file| file.length)
        .collect::<Vec<_>>()
        != expected_lengths
    {
        return Err("fixture payload geometry changed".into());
    }
    let v1 = match document {
        MetainfoDocument::V1 { metainfo, .. } if fixture.kind == "v1" => Some(metainfo),
        MetainfoDocument::Hybrid { metainfo_v1, .. } if fixture.kind == "hybrid" => {
            Some(metainfo_v1)
        }
        MetainfoDocument::V2 { .. } if fixture.kind == "v2" => None,
        _ => return Err("fixture kind disagrees with the real torrent document".into()),
    };
    let piece_length = fixture.piece_kib as u64 * 1024;
    let actual_piece_lengths = if let Some(metainfo) = v1 {
        if metainfo.info.piece_length as u64 != piece_length {
            return Err("piece length changed".into());
        }
        let total = match &metainfo.info.file_info {
            MetainfoFile::File(file) if fixture.kind == "v1" && fixture.layout == "single" => {
                if metainfo.info.name != "file-0.bin" || file.length != fixture.payload_bytes {
                    return Err("single file geometry changed".into());
                }
                file.length
            }
            MetainfoFile::Directory(directory)
                if !(fixture.kind == "v1" && fixture.layout == "single") =>
            {
                if metainfo.info.name != "bundle" {
                    return Err("directory name changed".into());
                }
                let regular: Vec<_> = directory
                    .files
                    .iter()
                    .filter(|file| !file.attributes.padding)
                    .collect();
                if regular.len() != fixture.payloads.len() {
                    return Err("regular file count changed".into());
                }
                for (index, file) in regular.iter().enumerate() {
                    if file.path != [format!("file-{index}.bin")]
                        || file.length != expected_lengths[index]
                    {
                        return Err("multifile geometry changed".into());
                    }
                }
                directory
                    .files
                    .iter()
                    .try_fold(0_u64, |sum, file| sum.checked_add(file.length))
                    .ok_or("size overflow")?
            }
            _ => return Err("fixture file/directory view changed".into()),
        };
        if metainfo.info.pieces.len() as u64 != total.div_ceil(piece_length) {
            return Err("SHA1 piece count changed".into());
        }
        (0..metainfo.info.pieces.len())
            .map(|index| piece_length.min(total - index as u64 * piece_length))
            .collect::<Vec<_>>()
    } else {
        let MetainfoDocument::V2 { metainfo, .. } = document else {
            unreachable!()
        };
        if metainfo.info.piece_length != piece_length
            || metainfo.info.files.len() != expected_lengths.len()
        {
            return Err("v2 geometry changed".into());
        }
        for (index, file) in metainfo.info.files.iter().enumerate() {
            if file.path != [format!("file-{index}.bin")] || file.length != expected_lengths[index]
            {
                return Err("v2 file geometry changed".into());
            }
        }
        (0..metainfo.piece_count())
            .map(|index| {
                metainfo
                    .piece_location(index)
                    .expect("valid piece count")
                    .length
            })
            .collect()
    };
    if actual_piece_lengths != fixture.piece_lengths {
        return Err("fixture piece geometry disagrees with metainfo".into());
    }
    let mut expected_valid = vec![true; actual_piece_lengths.len()];
    match fixture.condition.as_str() {
        "corrupt" => expected_valid[0] = false,
        "missing" => {
            for bit in expected_valid
                .iter_mut()
                .take(expected_lengths[0].div_ceil(piece_length) as usize)
            {
                *bit = false;
            }
        }
        "complete" => {}
        _ => unreachable!(),
    }
    if expected_valid != fixture.expected_valid {
        return Err("condition/expected recovery bits disagree".into());
    }
    for (index, file) in fixture.payloads.iter().enumerate() {
        match &file.sha256 {
            None if fixture.condition == "missing" && index == 0 => {}
            Some(hash)
                if !(fixture.condition == "missing" && index == 0)
                    && hash.len() == 64
                    && hash.bytes().all(|byte| byte.is_ascii_hexdigit()) => {}
            _ => return Err("payload digest/missing condition disagree".into()),
        }
    }
    Ok(())
}
fn reject_symlinks(root: &Path) -> AnyResult<()> {
    for item in std::fs::read_dir(root)? {
        let item = item?;
        let ty = item.file_type()?;
        if ty.is_symlink() {
            return Err("fixture tree must not contain symlinks".into());
        }
        if ty.is_dir() {
            reject_symlinks(&item.path())?;
        } else if !ty.is_file() {
            return Err("fixture tree must contain only regular files".into());
        }
    }
    Ok(())
}
fn check_state(
    fixture: &Fixture,
    verified: &[bool],
    finished: &[bool],
    downloaded: u64,
    uploaded: u64,
    left: u64,
) -> AnyResult<()> {
    let expected_left: u64 = fixture
        .piece_lengths
        .iter()
        .zip(&fixture.expected_valid)
        .filter(|(_, valid)| !**valid)
        .map(|(length, _)| *length)
        .sum();
    if verified != fixture.expected_valid
        || finished != fixture.expected_valid
        || downloaded != fixture.payload_bytes
        || uploaded != 17
        || left != expected_left
    {
        return Err("recovery progress or verified bits mismatch".into());
    }
    Ok(())
}
async fn run(options: &Options) -> AnyResult<Value> {
    let (root, fixture, document) = load(&options.root).await?;
    let actual;
    let elapsed;
    match document {
        MetainfoDocument::V1 { metainfo, .. }
        | MetainfoDocument::Hybrid {
            metainfo_v1: metainfo,
            ..
        } => {
            let requested = fixture::v1_file(metainfo, &fixture, &root, false);
            let mut manager = runtime(&root);
            let start = Instant::now();
            manager.load_data().await?;
            let loaded = manager
                .files
                .get(&fixture.identity)
                .ok_or("checkpoint identity missing")?;
            if loaded.dir_path.as_deref() != Some(root.join("download").to_string_lossy().as_ref())
            {
                return Err("checkpoint payload root changed".into());
            }
            if loaded.verified_pieces.iter().any(|valid| !*valid)
                || loaded.finished_pieces.iter().any(|finished| !*finished)
            {
                return Err(
                    "run requires fresh complete checkpoint claims; prepare a new fixture".into(),
                );
            }
            manager.add_file(requested).await?;
            elapsed = start.elapsed().as_nanos().try_into()?;
            let file = manager
                .files
                .get(&fixture.identity)
                .ok_or("restored task missing")?;
            check_state(
                &fixture,
                &file.verified_pieces,
                &file.finished_pieces,
                file.downloaded,
                file.uploaded,
                file.left,
            )?;
            actual = file.verified_pieces.clone();
        }
        MetainfoDocument::V2 {
            metainfo,
            info_hash,
            ..
        } => {
            let mut manager =
                V2FileManager::new(V2FileItem::new(metainfo, info_hash, root.join("download"))?);
            let start = Instant::now();
            manager
                .enable_persistence(root.join("download/.rbittorrent"))
                .await?;
            if manager.file().verified_pieces.iter().any(|valid| !*valid)
                || manager
                    .file()
                    .finished_pieces
                    .iter()
                    .any(|finished| !*finished)
            {
                return Err(
                    "run requires fresh complete checkpoint claims; prepare a new fixture".into(),
                );
            }
            manager.resume_from_disk().await?;
            elapsed = start.elapsed().as_nanos().try_into()?;
            let file = manager.file();
            check_state(
                &fixture,
                &file.verified_pieces,
                &file.finished_pieces,
                file.downloaded,
                file.uploaded,
                file.left,
            )?;
            actual = file.verified_pieces.clone();
        }
    }
    Ok(summary(&fixture, "run", Some(elapsed), Some(&actual), None))
}
fn check_v1_checkpoint(
    file: &FileItem,
    metainfo: &Metainfo,
    fixture: &Fixture,
    root: &Path,
) -> AnyResult<()> {
    let download_directory = root.join("download").to_string_lossy().into_owned();
    let source_path = root.join("source.torrent").to_string_lossy().into_owned();
    if file.id != fixture.identity
        || file.metainfo != *metainfo
        || file.total_size != fixture.bytes
        || file.selected_pieces != vec![true; fixture.piece_lengths.len()]
        || file.dir_path.as_deref() != Some(download_directory.as_str())
        || file.metainfo_file_path.as_deref() != Some(source_path.as_str())
    {
        return Err("persisted v1 identity, metadata, geometry or selection changed".into());
    }
    check_state(
        fixture,
        &file.verified_pieces,
        &file.finished_pieces,
        file.downloaded,
        file.uploaded,
        file.left,
    )
}

async fn verify(options: &Options) -> AnyResult<Value> {
    let (root, fixture, document) = load(&options.root).await?;
    for payload in &fixture.payloads {
        let path = root.join(&payload.relative_path);
        if let Some(expected) = &payload.sha256 {
            let mut file = tokio::fs::File::open(&path).await?;
            if file.metadata().await?.len() != payload.length {
                return Err("payload length changed".into());
            }
            let mut hash = Sha256::new();
            let mut buffer = vec![0; 64 * 1024];
            loop {
                let n = file.read(&mut buffer).await?;
                if n == 0 {
                    break;
                }
                hash.update(&buffer[..n]);
            }
            if hex::encode(hash.finalize()) != *expected {
                return Err("payload SHA256 changed during recovery".into());
            }
        } else if tokio::fs::try_exists(&path).await? {
            return Err("missing payload unexpectedly recreated".into());
        }
    }
    let checkpoint = match document {
        MetainfoDocument::V1 { metainfo, .. }
        | MetainfoDocument::Hybrid {
            metainfo_v1: metainfo,
            ..
        } => {
            let mut manager = runtime(&root);
            manager.load_data().await?;
            if manager.files.len() != 1 {
                return Err("checkpoint task set changed".into());
            }
            let file = manager
                .files
                .get(&fixture.identity)
                .ok_or("checkpoint task missing")?;
            check_v1_checkpoint(file, &metainfo, &fixture, &root)?;
            // Derive the sidecar location from the independently parsed source,
            // never from untrusted checkpoint metadata.
            let sidecar = root
                .join("download")
                .join(format!("{}.rbittorrent", metainfo.info.name));
            let sidecar_file = manager.read_file_state(&sidecar).await?;
            check_v1_checkpoint(&sidecar_file, &metainfo, &fixture, &root)?;
            file.verified_pieces.clone()
        }
        MetainfoDocument::V2 { .. } => {
            let state: Value = serde_json::from_slice(
                &tokio::fs::read(
                    root.join("download/.rbittorrent")
                        .join(format!("{}.v2.json", fixture.identity)),
                )
                .await?,
            )?;
            let hash: [u8; 32] = serde_json::from_value(state["info_hash"].clone())?;
            let selected: Vec<bool> = serde_json::from_value(state["selected_pieces"].clone())?;
            if hex::encode(hash) != fixture.identity
                || state["total_size"].as_u64() != Some(fixture.bytes)
                || selected != vec![true; fixture.piece_lengths.len()]
            {
                return Err("persisted v2 identity, size or selection changed".into());
            }
            let bits: Vec<bool> = serde_json::from_value(state["verified_pieces"].clone())?;
            let finished: Vec<bool> = serde_json::from_value(state["finished_pieces"].clone())?;
            let left: u64 = fixture
                .piece_lengths
                .iter()
                .zip(&bits)
                .filter(|(_, valid)| !**valid)
                .map(|(length, _)| *length)
                .sum();
            check_state(
                &fixture,
                &bits,
                &finished,
                state["downloaded"].as_u64().ok_or("missing downloaded")?,
                state["uploaded"].as_u64().ok_or("missing uploaded")?,
                left,
            )?;
            bits
        }
    };
    Ok(summary(&fixture, "verify", None, None, Some(&checkpoint)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_invalid_modes_sizes_and_traversal_without_touching_disk() {
        for args in [
            vec!["nope", "--root", "/tmp/new"],
            vec!["run", "--root", "relative"],
            vec!["run", "--root", "/tmp/../bad"],
            vec!["prepare", "--root", "/tmp/new", "--mib", "0"],
            vec!["prepare", "--root", "/tmp/new", "--piece-kib", "17"],
            vec!["run", "--root", "/tmp/new", "--kind", "v1"],
            vec!["verify", "--root", "/tmp/new", "--timing", "on"],
        ] {
            assert!(Options::parse(args.into_iter().map(str::to_owned)).is_err());
        }
    }
    #[tokio::test]
    async fn real_recovery_fixture_roundtrips_all_formats_and_damage_modes() {
        let temporary = tempfile::tempdir().unwrap();
        for kind in ["v1", "hybrid", "v2"] {
            for layout in ["single", "multi"] {
                for condition in ["complete", "corrupt", "missing"] {
                    let options = Options {
                        command: "prepare".into(),
                        root: temporary
                            .path()
                            .join(format!("{kind}-{layout}-{condition}")),
                        kind: kind.into(),
                        layout: layout.into(),
                        condition: condition.into(),
                        mib: 1,
                        piece_kib: 256,
                        timing: false,
                    };
                    prepare(&options).await.unwrap();
                    run(&options).await.unwrap();
                    verify(&options).await.unwrap();
                    assert!(prepare(&options).await.is_err());
                }
            }
        }
    }
    #[tokio::test]
    async fn fixture_metadata_cannot_relabel_the_real_source_or_expected_bits() {
        let temporary = tempfile::tempdir().unwrap();
        let options = Options {
            command: "prepare".into(),
            root: temporary.path().join("fixture"),
            kind: "v1".into(),
            layout: "single".into(),
            condition: "complete".into(),
            mib: 1,
            piece_kib: 256,
            timing: false,
        };
        prepare(&options).await.unwrap();
        let path = options.root.join("fixture.json");
        let original = tokio::fs::read(&path).await.unwrap();
        let mut altered: Value = serde_json::from_slice(&original).unwrap();
        altered["expected_valid"][0] = json!(false);
        tokio::fs::write(&path, serde_json::to_vec(&altered).unwrap())
            .await
            .unwrap();
        assert!(run(&options).await.is_err());
        let mut altered: Value = serde_json::from_slice(&original).unwrap();
        altered["payloads"][0]["relative_path"] = json!("../outside");
        tokio::fs::write(&path, serde_json::to_vec(&altered).unwrap())
            .await
            .unwrap();
        assert!(run(&options).await.is_err());
        let mut altered: Value = serde_json::from_slice(&original).unwrap();
        altered["kind"] = json!("hybrid");
        tokio::fs::write(&path, serde_json::to_vec(&altered).unwrap())
            .await
            .unwrap();
        assert!(run(&options).await.is_err());
        tokio::fs::write(&path, original).await.unwrap();
        assert_eq!(run(&options).await.unwrap()["v1_file_view"], "file");
        verify(&options).await.unwrap();
    }
    #[tokio::test]
    async fn verify_rejects_persisted_identity_selection_and_metadata_tampering() {
        let temporary = tempfile::tempdir().unwrap();
        for kind in ["v1", "hybrid"] {
            let options = Options {
                command: "prepare".into(),
                root: temporary.path().join(kind),
                kind: kind.into(),
                layout: "single".into(),
                condition: "complete".into(),
                mib: 1,
                piece_kib: 256,
                timing: false,
            };
            prepare(&options).await.unwrap();
            run(&options).await.unwrap();
            verify(&options).await.unwrap();
            let (root, fixture, document) = load(&options.root).await.unwrap();
            let metainfo = match document {
                MetainfoDocument::V1 { metainfo, .. }
                | MetainfoDocument::Hybrid {
                    metainfo_v1: metainfo,
                    ..
                } => metainfo,
                _ => unreachable!(),
            };
            let manifest = root.join("download/.rbittorrent/files.json");
            let sidecar = root
                .join("download")
                .join(format!("{}.rbittorrent", metainfo.info.name));
            for (path, is_manifest) in [(&manifest, true), (&sidecar, false)] {
                let original = tokio::fs::read(path).await.unwrap();
                for mutation in ["id", "selection", "metadata", "size", "directory", "source"] {
                    let mut altered: Value = serde_json::from_slice(&original).unwrap();
                    let state = if is_manifest {
                        &mut altered[&fixture.identity]
                    } else {
                        &mut altered
                    };
                    match mutation {
                        "id" => state["id"] = json!("wrong-task"),
                        "selection" => state["selected_pieces"][0] = json!(false),
                        "metadata" => {
                            // A valid blob with its matching content digest must still
                            // be rejected when it differs from source.torrent.
                            let mut wrong = metainfo.clone();
                            wrong.info.name = "other-payload".into();
                            let bytes = serde_json::to_vec(&wrong).unwrap();
                            let digest = hex::encode(Sha256::digest(&bytes));
                            let blob = path
                                .parent()
                                .unwrap()
                                .join(".checkpoint-meta")
                                .join(format!("{digest}.json"));
                            tokio::fs::write(blob, bytes).await.unwrap();
                            state["metainfo_blob"] = json!(digest);
                        }
                        "size" => state["total_size"] = json!(fixture.bytes + 1),
                        "directory" => {
                            state["dir_path"] = json!(root.join("other").to_string_lossy())
                        }
                        "source" => {
                            state["metainfo_file_path"] =
                                json!(root.join("other.torrent").to_string_lossy())
                        }
                        _ => unreachable!(),
                    }
                    tokio::fs::write(path, serde_json::to_vec(&altered).unwrap())
                        .await
                        .unwrap();
                    let error = verify(&options).await.unwrap_err();
                    assert_eq!(
                        error.to_string(),
                        "persisted v1 identity, metadata, geometry or selection changed",
                        "{kind}: {mutation}, manifest={is_manifest}"
                    );
                    tokio::fs::write(path, &original).await.unwrap();
                    verify(&options).await.unwrap();
                }
            }
        }
    }
}
