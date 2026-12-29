use crate::dht::observation::DhtObservation;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

pub const UNRESOLVED_RETENTION_SECONDS: u64 = 2 * 86400;
pub(super) const OBSERVATION_BATCH: usize = 100;
pub const PRUNE_BATCH_SIZE: usize = 5000;
const PRUNE_QUERY: &str = "SELECT id FROM torrents INDEXED BY discovery_expiry WHERE raw_info IS NULL AND status IN ('pending','fetching','retry_wait') AND first_seen<=?1 ORDER BY first_seen,id LIMIT ?2";

// Keep catalogue scans in a compact covering index rather than fetching rows
// containing large raw_info/files values through the worker queue index.
const SEARCH_FILTER: &str = "WHERE status='ready' AND (instr(lower(id),?1)>0 OR instr(lower(coalesce(v1_hash,'')),?1)>0 OR instr(lower(coalesce(v2_hash,'')),?1)>0 OR instr(lower(coalesce(name,'')),?1)>0)";
const SEARCH_INDEX: &str = "CREATE INDEX IF NOT EXISTS discovery_ready_search ON torrents(status,last_seen DESC,id ASC,name,v1_hash,v2_hash) WHERE status='ready'";
// One-time schema migrations are versioned so they never rescan the catalogue
// on later opens. The version backfill used to run every start; on a multi-GiB
// catalogue that meant minutes of reads before the service could serve HTTP.
const SCHEMA_VERSION: i64 = 1;
const VERSION_BACKFILL: &str =
    "UPDATE torrents SET version='v1',v1_hash=id WHERE status='ready' AND version='unknown'";

pub const MAX_METADATA: usize = 4 * 1024 * 1024;
pub type StoreResult<T> = Result<T, String>;

#[derive(Clone)]
pub struct DiscoveryStore(Arc<Mutex<Connection>>);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredTorrent {
    pub id: String,
    pub version: String,
    pub v1_hash: Option<String>,
    pub v2_hash: Option<String>,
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

const COLUMNS: &str = "id,name,total_bytes,file_count,first_seen,last_seen,observations,source,status,attempts,next_retry_at,error,version,v1_hash,v2_hash";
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
        version: r.get(12)?,
        v1_hash: r.get(13)?,
        v2_hash: r.get(14)?,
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
            db.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA max_page_count=4294967294; PRAGMA busy_timeout=3000;
                CREATE TABLE IF NOT EXISTS torrents (
                  id TEXT PRIMARY KEY, name TEXT, total_bytes INTEGER, file_count INTEGER NOT NULL DEFAULT 0,
                  first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL, observations INTEGER NOT NULL DEFAULT 1,
                  source TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                  next_retry_at INTEGER NOT NULL DEFAULT 0, error TEXT, raw_info BLOB, files TEXT NOT NULL DEFAULT '[]');
                CREATE INDEX IF NOT EXISTS work ON torrents(status,next_retry_at);
                CREATE INDEX IF NOT EXISTS discovery_claim ON torrents(next_retry_at,first_seen,id) WHERE status IN ('pending','retry_wait');
                CREATE INDEX IF NOT EXISTS discovery_expiry ON torrents(first_seen,id) WHERE raw_info IS NULL AND status IN ('pending','fetching','retry_wait');
                CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL);
                INSERT OR IGNORE INTO settings VALUES (1,0);
                CREATE TABLE IF NOT EXISTS collector_options (id INTEGER PRIMARY KEY CHECK(id=1), value TEXT NOT NULL);
                INSERT OR IGNORE INTO collector_options VALUES (1,'{}');
                CREATE TABLE IF NOT EXISTS discovery_aliases (alias TEXT PRIMARY KEY, canonical TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS discovery_alias_target ON discovery_aliases(canonical);
                CREATE TABLE IF NOT EXISTS storage_pause (id INTEGER PRIMARY KEY CHECK(id=1), reason TEXT);
                INSERT OR IGNORE INTO storage_pause VALUES (1,NULL);
                UPDATE torrents SET status='pending' WHERE status='fetching';").map_err(|e|e.to_string())?;
            let columns: Vec<String> = db.prepare("PRAGMA table_info(torrents)").map_err(|e|e.to_string())?
                .query_map([], |r| r.get(1)).map_err(|e|e.to_string())?
                .collect::<Result<_,_>>().map_err(|e|e.to_string())?;
            for (name, declaration) in [("version", "TEXT NOT NULL DEFAULT 'unknown'"), ("v1_hash", "TEXT"), ("v2_hash", "TEXT")] {
                if !columns.iter().any(|column| column == name) {
                    db.execute_batch(&format!("ALTER TABLE torrents ADD COLUMN {name} {declaration}")).map_err(|e|e.to_string())?;
                }
            }
            let schema_version = db.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0)).map_err(|e|e.to_string())?;
            if schema_version < SCHEMA_VERSION {
                db.execute_batch(VERSION_BACKFILL).map_err(|e|e.to_string())?;
                db.execute_batch(&format!("PRAGMA user_version={SCHEMA_VERSION}")).map_err(|e|e.to_string())?;
            }
            db.execute_batch(SEARCH_INDEX).map_err(|e|e.to_string())?;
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
    pub async fn options(&self) -> StoreResult<super::options::CollectorOptions> {
        self.call(|db| read_options(db)).await
    }
    pub async fn set_options(
        &self,
        mut options: super::options::CollectorOptions,
    ) -> StoreResult<()> {
        options.validate()?;
        options.failed_retention_days = Some(2);
        self.call(move |db| {
            let tx = db
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| e.to_string())?;
            let value = serde_json::to_string(&options).map_err(|e| e.to_string())?;
            tx.execute("UPDATE collector_options SET value=?1 WHERE id=1", [value])
                .map_err(|e| e.to_string())?;
            tx.execute("UPDATE storage_pause SET reason=NULL WHERE id=1", [])
                .map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())?;
            Ok(())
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
        self.observe_source(event, false).await
    }
    pub async fn observe_source(&self, event: DhtObservation, local: bool) -> StoreResult<bool> {
        self.observe_batch(vec![(event, local)]).await.map(|_| true)
    }
    /// Preserve arrival-order first_seen and source, even for out-of-order timestamps.
    /// Alias resolution and upserts share one transaction with metadata promotion.
    pub(super) async fn observe_batch(
        &self,
        events: Vec<(DhtObservation, bool)>,
    ) -> StoreResult<usize> {
        if events.len() > OBSERVATION_BATCH {
            return Err("too many discovery observations".into());
        }
        if events.is_empty() {
            return Ok(0);
        }
        self.call(move |db| {
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| e.to_string())?;
            let mut rows = std::collections::BTreeMap::new();
            for (event, local) in events {
                let id = resolve_id(&tx, &hex::encode(event.key))?;
                let source = if local { "lsd" } else if event.peer.is_some() { "announce_peer" } else { "get_peers" };
                let seen = sql_int(event.seen_at)?;
                let row = rows.entry(id).or_insert((seen, seen, 0i64, source));
                row.1 = row.1.max(seen);
                row.2 += 1;
                if source == "announce_peer" {
                    row.3 = source;
                }
            }
            let count = rows.len();
            {
                let mut stmt = tx.prepare_cached(
                    "INSERT INTO torrents(id,first_seen,last_seen,observations,source)
                     VALUES(?1,?2,?3,?4,?5) ON CONFLICT(id) DO UPDATE SET
                     last_seen=max(torrents.last_seen,excluded.last_seen),
                     observations=min(torrents.observations+excluded.observations,9007199254740991),
                     source=CASE WHEN excluded.source='announce_peer' THEN excluded.source ELSE torrents.source END"
                ).map_err(|e| e.to_string())?;
                for (id, (first, last, n, source)) in rows {
                    stmt.execute(params![id, first, last, n, source]).map_err(|e| e.to_string())?;
                }
            }
            tx.commit().map_err(|e| e.to_string())?;
            Ok(count)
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
            let filter=SEARCH_FILTER;
            let total:i64=db.query_row(&format!("SELECT count(*) FROM torrents INDEXED BY discovery_ready_search {filter}"),[&search],|r|r.get(0)).map_err(|e|e.to_string())?;
            let mut statement=db.prepare(&format!("SELECT {COLUMNS} FROM torrents INDEXED BY discovery_ready_search {filter} ORDER BY last_seen DESC,id ASC LIMIT ?2 OFFSET ?3")).map_err(|e|e.to_string())?;
            let items=statement.query_map(params![search,sql_int(limit.min(100))?,sql_int(offset)?],row).map_err(|e|e.to_string())?.collect::<Result<Vec<_>,_>>().map_err(|e|e.to_string())?;
            Ok(DiscoveryPage { items,total:total as u64,offset })
        }).await
    }
    pub async fn detail(&self, id: String, offset: usize) -> StoreResult<Option<DiscoveryDetail>> {
        self.call(move |db| {
            let id = resolve_id(db, &id)?;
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
            let tx=db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e|e.to_string())?;
            let paused: Option<String> = tx.query_row("SELECT reason FROM storage_pause WHERE id=1", [], |r| r.get(0)).map_err(|e|e.to_string())?;
            if let Some(reason) = paused { return Err(reason); }
            let options = read_options(&tx)?;
            if let Some(limit) = options.metadata_storage_bytes {
                let used: i64 = tx.query_row("SELECT coalesce(sum(length(raw_info)),0) FROM torrents", [], |r| r.get(0)).map_err(|e|e.to_string())?;
                if used as u64 >= limit { return Err("Metadata storage quota reached; increase or disable the quota to resume".into()); }
            }
            let id:Option<String>=tx.query_row("SELECT id FROM torrents INDEXED BY discovery_claim WHERE status IN ('pending','retry_wait') AND next_retry_at<=?1 AND first_seen>?2 ORDER BY next_retry_at,first_seen,id LIMIT 1",params![sql_int(now)?, sql_int(now)?.saturating_sub(UNRESOLVED_RETENTION_SECONDS as i64)],|r|r.get(0)).optional().map_err(|e|e.to_string())?;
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
        self.call(move |db| { db.execute("UPDATE torrents SET status='retry_wait',error='Metadata unavailable; retry scheduled',next_retry_at=?2+min(3600,30*(1 << min(attempts,7))) WHERE id=?1 AND status='fetching'",params![id,sql_int(now)?]).map_err(|e|e.to_string())?; Ok(()) }).await
    }
    pub async fn exclude(&self, id: String) -> StoreResult<()> {
        self.call(move |db|{let id=resolve_id(db,&id)?;db.execute("UPDATE torrents SET status='excluded',name=NULL,total_bytes=NULL,file_count=0,raw_info=NULL,files='[]',error=NULL WHERE id=?1",[id]).map_err(|e|e.to_string())?;Ok(())}).await
    }
    pub async fn save_metadata(&self, id: String, raw: Vec<u8>) -> StoreResult<()> {
        let options = self.options().await?;
        let parsed = super::validate_metadata_with_limit(&id, &raw, options.max_metadata_bytes)?;
        self.call(move |db| {
            let tx=db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e|e.to_string())?;
            let original = resolve_id(&tx, &id)?;
            // Cleanup may have removed an in-flight job. Do not recreate rows or aliases.
            if !tx.query_row("SELECT EXISTS(SELECT 1 FROM torrents WHERE id=?1)", [&original], |r| r.get::<_, bool>(0)).map_err(|e|e.to_string())? { return Ok(()); }
            let mut aliases = vec![id, original.clone(), parsed.id.clone()];
            aliases.extend(parsed.v1_hash.clone());
            if let Some(v2) = &parsed.v2_hash { aliases.extend([v2.clone(), v2[..40].to_owned()]); }
            aliases.sort(); aliases.dedup();
            for alias in &aliases {
                let target = resolve_id(&tx, alias)?;
                if target != *alias && target != parsed.id { return Err("conflicting metadata identity alias".into()); }
            }
            // Merge only verified aliases; in-flight jobs for a removed alias cannot recreate it.
            tx.execute("INSERT OR IGNORE INTO torrents(id,first_seen,last_seen,source,observations) SELECT ?1,first_seen,last_seen,source,0 FROM torrents WHERE id=?2", params![parsed.id, original]).map_err(|e|e.to_string())?;
            let mut excluded = parsed.private;
            for alias in &aliases {
                let status: Option<String> = tx.query_row("SELECT status FROM torrents WHERE id=?1", [alias], |r|r.get(0)).optional().map_err(|e|e.to_string())?;
                excluded |= status.as_deref() == Some("excluded");
                if alias != &parsed.id {
                    tx.execute("UPDATE torrents SET first_seen=min(first_seen,(SELECT first_seen FROM torrents WHERE id=?2)),last_seen=max(last_seen,(SELECT last_seen FROM torrents WHERE id=?2)),observations=min(9007199254740991,observations+(SELECT observations FROM torrents WHERE id=?2)) WHERE id=?1 AND EXISTS(SELECT 1 FROM torrents WHERE id=?2)", params![parsed.id,alias]).map_err(|e|e.to_string())?;
                    tx.execute("DELETE FROM torrents WHERE id=?1", [alias]).map_err(|e|e.to_string())?;
                }
                tx.execute("INSERT INTO discovery_aliases(alias,canonical) VALUES(?1,?2) ON CONFLICT(alias) DO UPDATE SET canonical=excluded.canonical",params![alias,parsed.id]).map_err(|e|e.to_string())?;
            }
            if excluded {
                tx.execute("UPDATE torrents SET status='excluded',name=NULL,total_bytes=NULL,file_count=0,raw_info=NULL,files='[]',error=NULL,version=?2,v1_hash=?3,v2_hash=?4 WHERE id=?1",params![parsed.id,parsed.version,parsed.v1_hash,parsed.v2_hash]).map_err(|e|e.to_string())?;
                tx.commit().map_err(|e|e.to_string())?;
                return Ok(());
            }
            let options = read_options(&tx)?;
            let used:i64=if options.metadata_storage_bytes.is_some() {
                tx.query_row("SELECT coalesce(sum(length(raw_info)),0) FROM torrents WHERE id!=?1",[&parsed.id],|r|r.get(0)).map_err(|e|e.to_string())?
            } else { 0 };
            if options.metadata_storage_bytes.is_some_and(|limit| used as u64 + raw.len() as u64 > limit) {
                // Roll back identity changes before pausing so the original queued key stays usable.
                tx.rollback().map_err(|e|e.to_string())?;
                let reason = "Metadata storage quota reached; increase or disable the quota to resume";
                db.execute("UPDATE storage_pause SET reason=?1 WHERE id=1", [reason]).map_err(|e|e.to_string())?;
                return Err(reason.into());
            }
            let files=serde_json::to_string(&parsed.files).map_err(|e|e.to_string())?;
            tx.execute("UPDATE torrents SET name=?2,total_bytes=?3,file_count=?4,raw_info=?5,files=?6,status='ready',error=NULL,next_retry_at=0,version=?7,v1_hash=?8,v2_hash=?9 WHERE id=?1 AND status!='excluded'",params![parsed.id,parsed.name,sql_int(parsed.total)?,parsed.files.len() as i64,raw,files,parsed.version,parsed.v1_hash,parsed.v2_hash]).map_err(|e|e.to_string())?;
            tx.commit().map_err(|e|e.to_string())?;Ok(())
        }).await
    }
    pub async fn raw_info(&self, id: String) -> StoreResult<Option<Vec<u8>>> {
        self.call(move |db| {
            let id = resolve_id(db, &id)?;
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

    /// Delete one bounded batch; recent observations do not extend unresolved lifetime.
    pub async fn prune_failed(&self, now: u64) -> StoreResult<Vec<String>> {
        self.call(move |db| {
            let Some(cutoff) = now.checked_sub(UNRESOLVED_RETENTION_SECONDS) else {
                return Ok(vec![]);
            };
            let tx = db
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| e.to_string())?;
            let ids = {
                let mut select = tx.prepare(PRUNE_QUERY).map_err(|e| e.to_string())?;
                select
                    .query_map(params![sql_int(cutoff)?, PRUNE_BATCH_SIZE as i64], |r| {
                        r.get::<_, String>(0)
                    })
                    .map_err(|e| e.to_string())?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| e.to_string())?
            };
            {
                let mut aliases = tx
                    .prepare("DELETE FROM discovery_aliases WHERE canonical=?1 OR alias=?1")
                    .map_err(|e| e.to_string())?;
                let mut records = tx
                    .prepare("DELETE FROM torrents WHERE id=?1")
                    .map_err(|e| e.to_string())?;
                for id in &ids {
                    aliases.execute([id]).map_err(|e| e.to_string())?;
                    records.execute([id]).map_err(|e| e.to_string())?;
                }
            }
            tx.commit().map_err(|e| e.to_string())?;
            Ok(ids)
        })
        .await
    }
}

fn resolve_id(db: &Connection, id: &str) -> StoreResult<String> {
    Ok(db
        .query_row(
            "SELECT canonical FROM discovery_aliases WHERE alias=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())?
        .unwrap_or_else(|| id.to_owned()))
}

fn read_options(db: &Connection) -> StoreResult<super::options::CollectorOptions> {
    let value: String = db
        .query_row("SELECT value FROM collector_options WHERE id=1", [], |r| {
            r.get(0)
        })
        .map_err(|e| e.to_string())?;
    let mut options: super::options::CollectorOptions =
        serde_json::from_str(&value).map_err(|e| e.to_string())?;
    options.validate()?;
    options.failed_retention_days = Some(2);
    Ok(options)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::{Digest, Sha1};

    #[tokio::test]
    async fn legacy_v1_database_migrates_without_losing_raw_info_or_settings() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(".rbittorrent");
        std::fs::create_dir_all(&path).unwrap();
        let legacy = Connection::open(path.join("discovery.sqlite")).unwrap();
        legacy.execute_batch("CREATE TABLE torrents (id TEXT PRIMARY KEY,name TEXT,total_bytes INTEGER,file_count INTEGER NOT NULL DEFAULT 0,first_seen INTEGER NOT NULL,last_seen INTEGER NOT NULL,observations INTEGER NOT NULL DEFAULT 1,source TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'pending',attempts INTEGER NOT NULL DEFAULT 0,next_retry_at INTEGER NOT NULL DEFAULT 0,error TEXT,raw_info BLOB,files TEXT NOT NULL DEFAULT '[]'); CREATE TABLE collector_options (id INTEGER PRIMARY KEY,value TEXT NOT NULL); INSERT INTO collector_options VALUES(1,'{\"pex\":true}');").unwrap();
        let raw = crate::discovery::tests::fixture(false);
        let id = hex::encode(Sha1::digest(&raw));
        legacy.execute("INSERT INTO torrents(id,name,total_bytes,first_seen,last_seen,source,status,raw_info) VALUES(?1,'test',1,1,1,'get_peers','ready',?2)",params![id,raw]).unwrap();
        drop(legacy);
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        let detail = db.detail(id.clone(), 0).await.unwrap().unwrap();
        assert_eq!(detail.torrent.version, "v1");
        assert_eq!(detail.torrent.v1_hash, Some(id.clone()));
        assert_eq!(db.raw_info(id).await.unwrap(), Some(raw));
        let options = db.options().await.unwrap();
        assert!(options.pex);
        assert_eq!(options.metadata_storage_bytes, None);
    }

    #[tokio::test]
    async fn version_backfill_runs_once_and_never_rescans_the_catalogue() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(".rbittorrent");
        std::fs::create_dir_all(&path).unwrap();
        let legacy = Connection::open(path.join("discovery.sqlite")).unwrap();
        legacy.execute_batch("CREATE TABLE torrents (id TEXT PRIMARY KEY,name TEXT,total_bytes INTEGER,file_count INTEGER NOT NULL DEFAULT 0,first_seen INTEGER NOT NULL,last_seen INTEGER NOT NULL,observations INTEGER NOT NULL DEFAULT 1,source TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'pending',attempts INTEGER NOT NULL DEFAULT 0,next_retry_at INTEGER NOT NULL DEFAULT 0,error TEXT,raw_info BLOB,files TEXT NOT NULL DEFAULT '[]');").unwrap();
        legacy
            .execute(
                "INSERT INTO torrents(id,name,total_bytes,first_seen,last_seen,source,status) VALUES('aa','legacy',1,1,1,'get_peers','ready')",
                [],
            )
            .unwrap();
        drop(legacy);
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        let migrated = db
            .call(|connection| {
                connection
                    .query_row(
                        "SELECT version,v1_hash FROM torrents WHERE id='aa'",
                        [],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
                    )
                    .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert_eq!(migrated, ("v1".to_owned(), Some("aa".to_owned())));
        let schema_version: i64 = db
            .call(|connection| {
                connection
                    .query_row("PRAGMA user_version", [], |row| row.get(0))
                    .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert_eq!(schema_version, SCHEMA_VERSION);
        db.call(|connection| {
            connection
                .execute(
                    "INSERT INTO torrents(id,status,first_seen,last_seen,source) VALUES('bb','ready',1,1,'get_peers')",
                    [],
                )
                .map_err(|e| e.to_string())
        })
        .await
        .unwrap();
        drop(db);
        let reopened = DiscoveryStore::open(root.path()).await.unwrap();
        let untouched: String = reopened
            .call(|connection| {
                connection
                    .query_row("SELECT version FROM torrents WHERE id='bb'", [], |row| {
                        row.get(0)
                    })
                    .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert_eq!(untouched, "unknown");
    }

    #[tokio::test]
    async fn quota_pauses_claims_and_configuration_resumes_without_losing_records() {
        let root = tempfile::tempdir().unwrap();
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        let raw = crate::discovery::tests::fixture(false);
        let key = Sha1::digest(&raw).into();
        db.observe(DhtObservation {
            key,
            peer: None,
            seen_at: 1,
        })
        .await
        .unwrap();
        let mut options = super::super::options::CollectorOptions {
            metadata_storage_bytes: Some(1),
            ..Default::default()
        };
        db.set_options(options.clone()).await.unwrap();
        let id = db.claim(1).await.unwrap().unwrap();
        assert!(db.save_metadata(id.clone(), raw.clone()).await.is_err());
        db.reset_fetching().await.unwrap();
        assert!(db.claim(2).await.is_err());
        drop(db);
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        assert!(db.claim(2).await.is_err());
        options.metadata_storage_bytes = None;
        db.set_options(options).await.unwrap();
        assert_eq!(db.claim(2).await.unwrap(), Some(id.clone()));
        db.save_metadata(id.clone(), raw.clone()).await.unwrap();
        assert_eq!(db.raw_info(id).await.unwrap(), Some(raw));
    }

    #[tokio::test]
    async fn default_storage_accepts_more_than_the_old_sixty_four_mib_quota() {
        let root = tempfile::tempdir().unwrap();
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        db.call(|db| {
            db.execute("INSERT INTO torrents(id,first_seen,last_seen,source,status,raw_info) VALUES('existing',1,1,'get_peers','ready',zeroblob(67108864))",[]).map_err(|e|e.to_string())?;
            Ok(())
        }).await.unwrap();
        let raw = crate::discovery::tests::fixture(false);
        let key = Sha1::digest(&raw).into();
        db.observe(DhtObservation {
            key,
            peer: None,
            seen_at: 1,
        })
        .await
        .unwrap();
        db.save_metadata(hex::encode(key), raw).await.unwrap();
    }

    #[tokio::test]
    async fn catalogue_search_uses_covering_index_and_preserves_filter_and_page() {
        let root = tempfile::tempdir().unwrap();
        let store = DiscoveryStore::open(root.path()).await.unwrap();
        store.call(|db| {
            db.execute_batch("INSERT INTO torrents(id,name,first_seen,last_seen,source,status,v1_hash,raw_info) VALUES ('aa','Alpha linux',1,5,'get_peers','ready','aa',zeroblob(1048576)),('bb','Beta linux',1,6,'get_peers','ready','bb',zeroblob(1048576)),('cc','linux pending',1,9,'get_peers','pending',NULL,NULL);").unwrap();
            for sql in [
                format!("SELECT count(*) FROM torrents INDEXED BY discovery_ready_search {SEARCH_FILTER}"),
                format!("SELECT id,name FROM torrents INDEXED BY discovery_ready_search {SEARCH_FILTER} ORDER BY last_seen DESC,id ASC LIMIT 50"),
            ] {
                let mut stmt = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
                let plan = stmt.query_map(["linux"], |r|r.get::<_,String>(3)).unwrap().collect::<Result<Vec<_>,_>>().unwrap();
                assert!(plan.iter().any(|p|p.contains("COVERING INDEX discovery_ready_search")), "{plan:?}");
                assert!(!plan.iter().any(|p|p.contains("TEMP B-TREE")), "{plan:?}");
            }
            Ok(())
        }).await.unwrap();
        let page = store.list("  LINUX  ".into(), 1, 1).await.unwrap();
        assert_eq!(page.total, 2);
        assert_eq!(page.items[0].id, "aa");
        assert_eq!(
            store.list("bb".into(), 0, 50).await.unwrap().items[0].id,
            "bb"
        );
        assert_eq!(store.list("absent".into(), 0, 50).await.unwrap().total, 0);
        store
            .call(|db| {
                db.execute_batch("DROP INDEX discovery_ready_search")
                    .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        drop(store);
        let reopened = DiscoveryStore::open(root.path()).await.unwrap();
        assert_eq!(reopened.list("".into(), 0, 50).await.unwrap().total, 2);
    }

    #[tokio::test]
    async fn retention_is_batched_and_claim_skips_expired_work_without_sorting() {
        let root = tempfile::tempdir().unwrap();
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        db.call(|db| {
            db.execute_batch("WITH RECURSIVE n(x) AS (SELECT 0 UNION ALL SELECT x+1 FROM n WHERE x<5000) INSERT INTO torrents(id,first_seen,last_seen,source) SELECT printf('%040x',x),0,0,'get_peers' FROM n;").map_err(|e|e.to_string())?;
            let mut stmt=db.prepare("EXPLAIN QUERY PLAN SELECT id FROM torrents INDEXED BY discovery_claim WHERE status IN ('pending','retry_wait') AND next_retry_at<=?1 AND first_seen>?2 ORDER BY next_retry_at,first_seen,id LIMIT 1").unwrap();
            let plan=stmt.query_map(params![200000,27200],|r|r.get::<_,String>(3)).unwrap().collect::<Result<Vec<_>,_>>().unwrap();
            assert!(plan.iter().any(|s|s.contains("discovery_claim")));
            assert!(!plan.iter().any(|s|s.contains("TEMP B-TREE")));
            let mut stmt=db.prepare(&format!("EXPLAIN QUERY PLAN {PRUNE_QUERY}")).unwrap();
            let plan=stmt.query_map(params![27200,5000],|r|r.get::<_,String>(3)).unwrap().collect::<Result<Vec<_>,_>>().unwrap();
            assert!(plan.iter().any(|s|s.contains("discovery_expiry")),"{plan:?}");
            assert!(!plan.iter().any(|s|s.contains("TEMP B-TREE")),"{plan:?}");
            Ok(())
        }).await.unwrap();
        assert!(db.claim(200000).await.unwrap().is_none());
        assert_eq!(db.prune_failed(200000).await.unwrap().len(), 5000);
        assert_eq!(db.prune_failed(200000).await.unwrap().len(), 1);
        assert!(db.prune_failed(200000).await.unwrap().is_empty());
        db.set_options(super::super::options::CollectorOptions {
            failed_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(db.options().await.unwrap().failed_retention_days, Some(2));
    }

    #[tokio::test]
    async fn retention_deletes_unresolved_at_two_days_even_when_recently_observed() {
        let root = tempfile::tempdir().unwrap();
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        db.call(|db| {
            for (id, status, first, raw) in [
                ("pending", "pending", 100, None), ("fetching", "fetching", 100, None),
                ("retry", "retry_wait", 100, None), ("young", "pending", 101, None),
                ("ready", "ready", 1, Some(vec![1u8])),
                ("excluded", "excluded", 1, None), ("has_raw", "retry_wait", 1, Some(vec![2u8])),
            ] {
                db.execute("INSERT INTO torrents(id,status,first_seen,last_seen,source,raw_info) VALUES(?1,?2,?3,172900,'get_peers',?4)",params![id,status,first,raw]).map_err(|e|e.to_string())?;
            }
            db.execute("INSERT INTO discovery_aliases VALUES('alias','retry')",[]).map_err(|e|e.to_string())?;
            db.execute("UPDATE collector_options SET value='{}'",[]).map_err(|e|e.to_string())?;
            Ok(())
        }).await.unwrap();
        db.prune_failed(172900).await.unwrap();
        for id in ["pending", "fetching", "retry"] {
            assert!(db.detail(id.into(), 0).await.unwrap().is_none(), "{id}");
        }
        for id in ["young", "ready", "has_raw"] {
            assert!(db.detail(id.into(), 0).await.unwrap().is_some(), "{id}");
        }
        db.call(|db| {
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM torrents WHERE id='excluded'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
                1
            );
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM discovery_aliases WHERE alias='alias'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
                0
            );
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn late_metadata_cannot_leave_aliases_for_a_deleted_record() {
        let root = tempfile::tempdir().unwrap();
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        let raw = crate::discovery::tests::fixture(false);
        let key = Sha1::digest(&raw).into();
        let id = hex::encode(key);
        db.observe(DhtObservation {
            key,
            peer: None,
            seen_at: 1,
        })
        .await
        .unwrap();
        db.claim(1).await.unwrap();
        db.prune_failed(172801).await.unwrap();
        db.save_metadata(id.clone(), raw).await.unwrap();
        assert!(db.detail(id, 0).await.unwrap().is_none());
        db.call(|db| {
            assert_eq!(
                db.query_row("SELECT count(*) FROM discovery_aliases", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn metadata_size_limit_is_configurable_and_old_database_page_cap_is_removed() {
        let root = tempfile::tempdir().unwrap();
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        let raw = crate::discovery::tests::fixture(false);
        let key = Sha1::digest(&raw).into();
        db.observe(DhtObservation {
            key,
            peer: None,
            seen_at: 1,
        })
        .await
        .unwrap();
        db.set_options(super::super::options::CollectorOptions {
            max_metadata_bytes: raw.len() - 1,
            ..Default::default()
        })
        .await
        .unwrap();
        assert!(
            db.save_metadata(hex::encode(key), raw.clone())
                .await
                .is_err()
        );
        db.set_options(Default::default()).await.unwrap();
        db.save_metadata(hex::encode(key), raw).await.unwrap();
        db.call(|db| {
            db.execute_batch("PRAGMA max_page_count=32768")
                .map_err(|e| e.to_string())?;
            Ok(())
        })
        .await
        .unwrap();
        drop(db);
        let db = DiscoveryStore::open(root.path()).await.unwrap();
        let max: i64 = db
            .call(|db| {
                db.query_row("PRAGMA max_page_count", [], |r| r.get(0))
                    .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert!(max > 32768);
    }
    #[tokio::test]
    async fn records_above_ten_thousand_remain_queued_and_deduplicated() {
        let root = tempfile::tempdir().unwrap();
        let store = DiscoveryStore::open(root.path()).await.unwrap();
        store.call(|db| {
            db.execute_batch("WITH RECURSIVE n(x) AS (SELECT 0 UNION ALL SELECT x+1 FROM n WHERE x<9999) INSERT INTO torrents(id,first_seen,last_seen,source) SELECT printf('%040x',x),1,1,'get_peers' FROM n;").map_err(|e|e.to_string())?;Ok(())
        }).await.unwrap();
        assert!(
            store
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
        assert_eq!(store.list("".into(), 0, 1000).await.unwrap().items.len(), 0);
        assert_eq!(store.list("".into(), 0, 100).await.unwrap().total, 0);
        store
            .call(|db| {
                db.execute(
                    "UPDATE torrents SET status='ready' WHERE id!=?1",
                    [hex::encode([255; 20])],
                )
                .map_err(|e| e.to_string())?;
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(store.claim(3).await.unwrap(), Some(hex::encode([255; 20])));
        assert_eq!(store.claim(3).await.unwrap(), None);
        assert_eq!(store.list("".into(), 0, 100).await.unwrap().total, 10_000);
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

#[cfg(test)]
mod batch_tests {
    use super::*;
    fn event(k: u8, t: u64, announce: bool) -> (DhtObservation, bool) {
        (
            DhtObservation {
                key: [k; 20],
                seen_at: t,
                peer: announce.then(|| "127.0.0.1:3322".parse().unwrap()),
            },
            false,
        )
    }
    #[tokio::test]
    async fn observations_merge_aliases_counts_times_and_announce_priority() {
        let root = tempfile::tempdir().unwrap();
        let store = DiscoveryStore::open(root.path()).await.unwrap();
        let id = hex::encode([1; 20]);
        store
            .0
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO discovery_aliases VALUES(?1,?2)",
                params![hex::encode([2; 20]), id],
            )
            .unwrap();
        let mut events = vec![event(1, 10, false), event(2, 8, true), event(1, 15, false)];
        events.extend((0..97).map(|_| event(1, 12, false)));
        assert_eq!(store.observe_batch(events).await.unwrap(), 1);
        let first = store.detail(id.clone(), 0).await.unwrap().unwrap().torrent;
        assert_eq!(
            (first.first_seen, first.last_seen, first.observations),
            (10, 15, 100)
        );
        assert_eq!(first.source, "announce_peer");
        store
            .observe_batch(vec![event(2, 20, false)])
            .await
            .unwrap();
        let next = store.detail(id, 0).await.unwrap().unwrap().torrent;
        assert_eq!(
            (next.last_seen, next.observations, next.source.as_str()),
            (20, 101, "announce_peer")
        );
    }
    #[tokio::test]
    async fn batch_limit_and_transaction_failure_leave_no_partial_commit() {
        let root = tempfile::tempdir().unwrap();
        let store = DiscoveryStore::open(root.path()).await.unwrap();
        assert_eq!(store.observe_batch(vec![]).await.unwrap(), 0);
        assert!(
            store
                .observe_batch(vec![event(1, 2, false); 101])
                .await
                .is_err()
        );
        store.0.lock().unwrap().execute_batch("CREATE TRIGGER reject_two BEFORE INSERT ON torrents WHEN NEW.first_seen=2 BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
        assert!(
            store
                .observe_batch(vec![event(1, 1, false), event(2, 2, false)])
                .await
                .is_err()
        );
        assert!(
            store
                .detail(hex::encode([1; 20]), 0)
                .await
                .unwrap()
                .is_none()
        );
    }
}
