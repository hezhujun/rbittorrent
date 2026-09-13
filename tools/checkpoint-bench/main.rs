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
    manager.save_file_state(&file).await?;
    let mut samples = Vec::new();
    for _ in 0..20 {
        file.uploaded = file.uploaded.checked_add(1).ok_or("counter overflow")?;
        let start = Instant::now();
        manager.save_file_state(&file).await?;
        samples.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    samples.sort_by(f64::total_cmp);
    let sidecar = directory
        .as_path()
        .join(format!("{}.rbittorrent", file.metainfo.info.name));
    println!(
        "{}",
        serde_json::json!({
            "iterations": samples.len(), "median_ms": samples[10], "min_ms": samples[0],
            "max_ms": samples[19], "total_ms": samples.iter().sum::<f64>(),
            "manifest_bytes": tokio::fs::metadata(manifest).await?.len(),
            "sidecar_bytes": tokio::fs::metadata(sidecar).await?.len(),
        })
    );
    tokio::fs::remove_dir_all(directory).await?;
    Ok(())
}
