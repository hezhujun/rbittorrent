use crate::dht::observation::DhtObservation;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

pub const MAX_RECORDS: u64 = 10_000;
pub const MAX_METADATA: usize = 4 * 1024 * 1024;
const MAX_STORED_METADATA: u64 = 64 * 1024 * 1024;
pub type StoreResult<T> = Result<T, String>;

#[derive(Clone)]
pub struct DiscoveryStore(Arc<Mutex<Connection>>);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredTorrent {
    pub id: String,
    pub name: Option<String>,
    pub total_bytes: Option<u64>,
    pub file_count: usize,
    pub first_seen: u64,
    pub last_seen: u64,
    pub observations: u64,
    pub source: String,
    pub status: String,
    pub attempts: u32,
    pub next_retry_at: u64,
    pub error: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredFile {
    pub path: String,
    pub length: u64,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveryPage {
    pub items: Vec<DiscoveredTorrent>,
    pub total: u64,
    pub offset: u64,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveryDetail {
    pub torrent: DiscoveredTorrent,
    pub files: Vec<DiscoveredFile>,
    pub file_offset: usize,
}

fn sql_int(value: u64) -> StoreResult<i64> {
    i64::try_from(value).map_err(|_| "integer exceeds SQLite range".into())
}

const COLUMNS: &str = "id,name,total_bytes,file_count,first_seen,last_seen,observations,source,status,attempts,next_retry_at,error";
fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<DiscoveredTorrent> {
    Ok(DiscoveredTorrent {
        id: r.get(0)?,
        name: r.get(1)?,
        total_bytes: r.get::<_, Option<i64>>(2)?.map(|v| v as u64),
        file_count: r.get::<_, i64>(3)? as usize,
        first_seen: r.get::<_, i64>(4)? as u64,
        last_seen: r.get::<_, i64>(5)? as u64,
        observations: r.get::<_, i64>(6)? as u64,
        source: r.get(7)?,
        status: r.get(8)?,
        attempts: r.get(9)?,
        next_retry_at: r.get::<_, i64>(10)? as u64,
        error: r.get(11)?,
    })
}
impl DiscoveryStore {
    pub async fn open(root: &Path) -> StoreResult<Self> {
        let path = root.join(".rbittorrent/discovery.sqlite");
        tokio::task::spawn_blocking(move || {
            let parent = path.parent().unwrap();
            std::fs::create_dir_all(parent).map_err(|e|e.to_string())?;
            if std::fs::symlink_metadata(parent).map_err(|e|e.to_string())?.file_type().is_symlink() { return Err("discovery directory must not be a symlink".into()); }
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)] { use std::os::unix::fs::OpenOptionsExt; options.mode(0o600); }
            match options.open(&path) {
                Ok(_) => (),
                Err(e) if e.kind()==std::io::ErrorKind::AlreadyExists => {
                    if !std::fs::symlink_metadata(&path).map_err(|e|e.to_string())?.file_type().is_file() { return Err("discovery database must be a regular file".into()); }
                }
                Err(e) => return Err(e.to_string()),
            }
            #[cfg(unix)] { use std::os::unix::fs::PermissionsExt; std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).map_err(|e|e.to_string())?; }
            let db = Connection::open(path).map_err(|e|e.to_string())?;
            db.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA max_page_count=32768; PRAGMA busy_timeout=3000;
                CREATE TABLE IF NOT EXISTS torrents (
                  id TEXT PRIMARY KEY, name TEXT, total_bytes INTEGER, file_count INTEGER NOT NULL DEFAULT 0,
                  first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL, observations INTEGER NOT NULL DEFAULT 1,
                  source TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                  next_retry_at INTEGER NOT NULL DEFAULT 0, error TEXT, raw_info BLOB, files TEXT NOT NULL DEFAULT '[]');
                CREATE INDEX IF NOT EXISTS work ON torrents(status,next_retry_at);
                CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL);
                INSERT OR IGNORE INTO settings VALUES (1,1);
                UPDATE torrents SET status='pending' WHERE status='fetching';").map_err(|e|e.to_string())?;
            Ok(Self(Arc::new(Mutex::new(db))))
        }).await.map_err(|e|e.to_string())?
    }
    async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> StoreResult<T> + Send + 'static,
    ) -> StoreResult<T> {
        let db = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut connection = db.lock().map_err(|_| "discovery database lock poisoned")?;
            f(&mut connection)
        })
        .await
        .map_err(|e| e.to_string())?
    }
    pub async fn enabled(&self) -> StoreResult<bool> {
        self.call(|db| {
            db.query_row("SELECT enabled FROM settings WHERE id=1", [], |r| r.get(0))
                .map_err(|e| e.to_string())
        })
        .await
    }
    pub async fn set_enabled(&self, enabled: bool) -> StoreResult<()> {
        self.call(move |db| {
            db.execute("UPDATE settings SET enabled=?1 WHERE id=1", [enabled])
                .map_err(|e| e.to_string())?;
            Ok(())
        })
        .await
    }
    pub async fn observe(&self, event: DhtObservation) -> StoreResult<bool> {
        self.call(move |db| {
            let tx=db.transaction().map_err(|e|e.to_string())?;
            let id=hex::encode(event.key);
            let source=if event.peer.is_some(){"announce_peer"}else{"get_peers"};
            let updated=tx.execute("UPDATE torrents SET last_seen=max(last_seen,?2),observations=min(observations+1,9007199254740991),source=CASE WHEN ?3='announce_peer' THEN ?3 ELSE source END WHERE id=?1", params![id,sql_int(event.seen_at)?,source]).map_err(|e|e.to_string())?;
            if updated==0 {
                let count:i64=tx.query_row("SELECT count(*) FROM torrents",[],|r|r.get(0)).map_err(|e|e.to_string())?;
                if count>=MAX_RECORDS as i64 { return Ok(false); }
                tx.execute("INSERT INTO torrents(id,first_seen,last_seen,source) VALUES(?1,?2,?2,?3)",params![id,sql_int(event.seen_at)?,source]).map_err(|e|e.to_string())?;
            }
            tx.commit().map_err(|e|e.to_string())?; Ok(true)
        }).await
    }
    pub async fn list(
        &self,
        search: String,
        offset: u64,
        limit: u64,
    ) -> StoreResult<DiscoveryPage> {
        self.call(move |db| {
            let search=search.trim().to_lowercase();
            let filter="WHERE status!='excluded' AND (instr(lower(id),?1)>0 OR instr(lower(coalesce(name,'')),?1)>0)";
            let total:i64=db.query_row(&format!("SELECT count(*) FROM torrents {filter}"),[&search],|r|r.get(0)).map_err(|e|e.to_string())?;
            let mut statement=db.prepare(&format!("SELECT {COLUMNS} FROM torrents {filter} ORDER BY last_seen DESC,id ASC LIMIT ?2 OFFSET ?3")).map_err(|e|e.to_string())?;
            let items=statement.query_map(params![search,sql_int(limit.min(100))?,sql_int(offset)?],row).map_err(|e|e.to_string())?.collect::<Result<Vec<_>,_>>().map_err(|e|e.to_string())?;
            Ok(DiscoveryPage { items,total:total as u64,offset })
        }).await
    }
    pub async fn detail(&self, id: String, offset: usize) -> StoreResult<Option<DiscoveryDetail>> {
        self.call(move |db| {
            let torrent = db
                .query_row(
                    &format!("SELECT {COLUMNS} FROM torrents WHERE id=?1 AND status!='excluded'"),
                    [&id],
                    row,
                )
                .optional()
                .map_err(|e| e.to_string())?;
            let Some(torrent) = torrent else {
                return Ok(None);
            };
            let files: String = db
                .query_row("SELECT files FROM torrents WHERE id=?1", [&id], |r| {
                    r.get(0)
                })
                .map_err(|e| e.to_string())?;
            let files: Vec<DiscoveredFile> =
                serde_json::from_str(&files).map_err(|e| e.to_string())?;
            Ok(Some(DiscoveryDetail {
                torrent,
                files: files.into_iter().skip(offset).take(100).collect(),
                file_offset: offset,
            }))
        })
        .await
    }
    pub async fn claim(&self, now: u64) -> StoreResult<Option<String>> {
        self.call(move |db| {
            let tx=db.transaction().map_err(|e|e.to_string())?;
            let id:Option<String>=tx.query_row("SELECT id FROM torrents WHERE status IN ('pending','retry_wait') AND next_retry_at<=?1 ORDER BY next_retry_at,first_seen,id LIMIT 1",[sql_int(now)?],|r|r.get(0)).optional().map_err(|e|e.to_string())?;
            if let Some(id)=&id { tx.execute("UPDATE torrents SET status='fetching',attempts=attempts+1 WHERE id=?1",[id]).map_err(|e|e.to_string())?; }
            tx.commit().map_err(|e|e.to_string())?; Ok(id)
        }).await
    }
    pub async fn reset_fetching(&self) -> StoreResult<()> {
        self.call(|db| {
            db.execute(
                "UPDATE torrents SET status='pending' WHERE status='fetching'",
                [],
            )
            .map_err(|e| e.to_string())?;
            Ok(())
        })
        .await
    }
    pub async fn failed(&self, id: String, now: u64) -> StoreResult<()> {
        self.call(move |db| { db.execute("UPDATE torrents SET status='retry_wait',error='Metadata unavailable (v1 only); retry scheduled',next_retry_at=?2+min(3600,30*(1 << min(attempts,7))) WHERE id=?1 AND status='fetching'",params![id,sql_int(now)?]).map_err(|e|e.to_string())?; Ok(()) }).await
    }
    pub async fn exclude(&self, id: String) -> StoreResult<()> {
        self.call(move |db|{db.execute("UPDATE torrents SET status='excluded',name=NULL,total_bytes=NULL,file_count=0,raw_info=NULL,files='[]',error=NULL WHERE id=?1",[id]).map_err(|e|e.to_string())?;Ok(())}).await
    }
    pub async fn save_metadata(&self, id: String, raw: Vec<u8>) -> StoreResult<()> {
        let parsed = super::validate_metadata(&id, &raw)?;
        if parsed.private {
            return self.exclude(id).await;
        }
        self.call(move |db| {
            let tx=db.transaction().map_err(|e|e.to_string())?;
            let used:i64=tx.query_row("SELECT coalesce(sum(length(raw_info)),0) FROM torrents WHERE id!=?1",[&id],|r|r.get(0)).map_err(|e|e.to_string())?;
            if used as u64+raw.len() as u64>MAX_STORED_METADATA { return Err("discovery metadata quota reached".into()); }
            let files=serde_json::to_string(&parsed.files).map_err(|e|e.to_string())?;
            tx.execute("UPDATE torrents SET name=?2,total_bytes=?3,file_count=?4,raw_info=?5,files=?6,status='ready',error=NULL,next_retry_at=0 WHERE id=?1 AND status!='excluded'",params![id,parsed.name,sql_int(parsed.total)?,parsed.files.len() as i64,raw,files]).map_err(|e|e.to_string())?;
            tx.commit().map_err(|e|e.to_string())?;Ok(())
        }).await
    }
    pub async fn raw_info(&self, id: String) -> StoreResult<Option<Vec<u8>>> {
        self.call(move |db| {
            db.query_row(
                "SELECT raw_info FROM torrents WHERE id=?1 AND status='ready'",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn quota_rejects_new_keys_but_allows_updates_and_preserves_ready_entries() {
        let root = tempfile::tempdir().unwrap();
        let store = DiscoveryStore::open(root.path()).await.unwrap();
        store.call(|db| {
            db.execute_batch("WITH RECURSIVE n(x) AS (SELECT 0 UNION ALL SELECT x+1 FROM n WHERE x<9999) INSERT INTO torrents(id,first_seen,last_seen,source) SELECT printf('%040x',x),1,1,'get_peers' FROM n;").map_err(|e|e.to_string())?;Ok(())
        }).await.unwrap();
        assert!(
            !store
                .observe(DhtObservation {
                    key: [255; 20],
                    peer: None,
                    seen_at: 2
                })
                .await
                .unwrap()
        );
        assert!(
            store
                .observe(DhtObservation {
                    key: [0; 20],
                    peer: None,
                    seen_at: 2
                })
                .await
                .unwrap()
        );
        assert_eq!(
            store.list("".into(), 0, 1000).await.unwrap().items.len(),
            100
        );
        assert_eq!(
            store.list("".into(), 0, 100).await.unwrap().total,
            MAX_RECORDS
        );
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn database_is_owner_only_and_refuses_symlink() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let root = tempfile::tempdir().unwrap();
        let store = DiscoveryStore::open(root.path()).await.unwrap();
        drop(store);
        let path = root.path().join(".rbittorrent/discovery.sqlite");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        std::fs::remove_file(&path).unwrap();
        let victim = root.path().join("victim");
        std::fs::write(&victim, b"keep").unwrap();
        symlink(&victim, &path).unwrap();
        assert!(DiscoveryStore::open(root.path()).await.is_err());
        assert_eq!(std::fs::read(victim).unwrap(), b"keep");
    }
}
