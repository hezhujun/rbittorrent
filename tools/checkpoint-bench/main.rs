//! Measures the production v1 checkpoint path against an existing state fixture.
//! The fixture is read-only; every write goes to a disposable sibling directory.
use rbittorrent::file_manager::{FileItem, RuntimeDataManager};
use std::error::Error;
use std::time::Instant;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let fixture = std::env::args()
        .nth(1)
        .ok_or("expected state fixture path")?;
    let parent = std::env::args()
        .nth(2)
        .ok_or("expected scratch parent directory")?;
    let directory = std::path::PathBuf::from(parent)
        .join(format!("checkpoint-bench-{:016x}", rand::random::<u64>()));
    tokio::fs::create_dir(&directory).await?;
    let mut file: FileItem = serde_json::from_slice(&tokio::fs::read(fixture).await?)?;
    file.dir_path = Some(directory.to_string_lossy().into_owned());
    let manifest = directory.join(".rbittorrent/files.json");
    let manager = RuntimeDataManager::new(manifest.to_string_lossy().into_owned());
    let manager = if std::env::args().any(|arg| arg == "split") {
        manager.with_split_checkpoints()
    } else {
        manager
    };
    manager.save_file_state(&file).await?;
    let concurrent = std::env::args().nth(3).as_deref() == Some("concurrent");
    let wall_start = Instant::now();
    let mut samples = Vec::new();
    let expected_uploaded = file.uploaded.checked_add(20).ok_or("counter overflow")?;
    if concurrent {
        let snapshots: Vec<_> = (1..=20)
            .map(|index| {
                let mut snapshot = file.clone();
                snapshot.uploaded += index;
                snapshot
            })
            .collect();
        let results = futures_util::future::join_all(snapshots.iter().map(|snapshot| async {
            let start = Instant::now();
            manager.save_file_state(snapshot).await?;
            Ok::<_, Box<dyn Error>>(start.elapsed().as_secs_f64() * 1000.0)
        }))
        .await;
        for result in results {
            samples.push(result?);
        }
    } else {
        for _ in 0..20 {
            file.uploaded = file.uploaded.checked_add(1).ok_or("counter overflow")?;
            let start = Instant::now();
            manager.save_file_state(&file).await?;
            samples.push(start.elapsed().as_secs_f64() * 1000.0);
        }
    }
    let wall_ms = wall_start.elapsed().as_secs_f64() * 1000.0;
    let mut restored = RuntimeDataManager::new(manifest.to_string_lossy().into_owned());
    restored.load_data().await?;
    let persisted = restored.files;
    if persisted[&file.id].uploaded != expected_uploaded {
        return Err("checkpoint lost a cumulative update".into());
    }
    samples.sort_by(f64::total_cmp);
    let sidecar = directory
        .as_path()
        .join(format!("{}.rbittorrent", file.metainfo.info.name));
    println!(
        "{}",
        serde_json::json!({
            "concurrent": concurrent, "wall_ms": wall_ms, "iterations": samples.len(), "median_ms": samples[10], "min_ms": samples[0],
            "max_ms": samples[19], "total_ms": samples.iter().sum::<f64>(),
            "manifest_bytes": tokio::fs::metadata(manifest).await?.len(),
            "sidecar_bytes": tokio::fs::metadata(sidecar).await?.len(),
        })
    );
    tokio::fs::remove_dir_all(directory).await?;
    Ok(())
}
