//! Disk-backed, lossless outbound traversal; only live endpoint leases stay in memory.
use super::candidates::{MAX_PEER_CANDIDATES, PeerAttempt, failure_delay};
use crate::tracker::response::PeerInfo;
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex, atomic::Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::Instant;

#[cfg(test)]
mod tests {
    use super::*;
    fn peer(port: u16) -> PeerInfo {
        PeerInfo {
            ip: "127.0.0.1".into(),
            port,
            peer_id: None,
        }
    }
    async fn take(
        pool: &mut DurableCandidates,
        now: Instant,
    ) -> Result<Option<(PeerInfo, Arc<PeerAttempt>)>, String> {
        let item = pool.take_ready(now).await?;
        if let Some((peer, _)) = &item {
            pool.connected(peer);
        }
        Ok(item)
    }
    #[tokio::test]
    async fn more_than_memory_capacity_visits_every_peer_before_retry_and_resumes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let now = Instant::now();
        let mut pool = DurableCandidates::open(path.clone(), false, 2)
            .await
            .unwrap();
        pool.insert_batch((1..=4100).map(|p| (peer(p), false, false)).collect(), now)
            .await
            .unwrap();
        for expected in 1..=7 {
            let (p, lease) = take(&mut pool, now).await.unwrap().unwrap();
            assert_eq!(p.port, expected);
            pool.failed(&p, now, None).await.unwrap();
            drop(lease);
        }
        drop(pool);
        let mut pool = DurableCandidates::open(path, false, 2).await.unwrap();
        // Fast-forward only the test clock: completed failures must not preempt unseen peers.
        let now = Instant::now() + Duration::from_secs(1000);
        for expected in 8..=4100 {
            let (p, lease) = take(&mut pool, now).await.unwrap().unwrap();
            assert_eq!(p.port, expected);
            pool.failed(&p, now, None).await.unwrap();
            drop(lease);
            assert!(pool.active.len() <= 2);
        }
        let now = now + Duration::from_secs(1000);
        assert_eq!(take(&mut pool, now).await.unwrap().unwrap().0.port, 1);
    }
    #[tokio::test]
    async fn independent_groups_persist_demotion_and_static_priority() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let mut now = Instant::now();
        let mut pool = DurableCandidates::open(path.clone(), false, 8)
            .await
            .unwrap();
        pool.insert_batch(
            vec![
                (peer(1), true, false),
                (peer(2), false, true),
                (peer(3), false, false),
                (peer(4), false, false),
            ],
            now,
        )
        .await
        .unwrap();
        for _ in 0..5 {
            for expected in [1, 3, 2, 4] {
                let (p, l) = take(&mut pool, now).await.unwrap().unwrap();
                assert_eq!(p.port, expected);
                pool.failed(&p, now, None).await.unwrap();
                pool.failed(&p, now, None).await.unwrap();
                drop(l);
            }
            now += Duration::from_secs(601);
        }
        drop(pool);
        let mut pool = DurableCandidates::open(path, false, 8).await.unwrap();
        pool.insert_batch(vec![(peer(1), true, false)], now)
            .await
            .unwrap();
        let grades = pool
            .run(|c| {
                c.prepare("SELECT high,fixed,failures FROM peers ORDER BY id")?
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, bool>(0)?,
                            r.get::<_, bool>(1)?,
                            r.get::<_, u8>(2)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()
            })
            .await
            .unwrap();
        assert_eq!(grades[0], (false, false, 5));
        assert_eq!(grades[1], (true, true, 5));
    }
    #[tokio::test]
    async fn cancelled_inflight_resumes_without_failure_and_supply_promotes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let now = Instant::now();
        let mut pool = DurableCandidates::open(path.clone(), false, 1)
            .await
            .unwrap();
        pool.insert_batch(vec![(peer(1), false, false), (peer(2), false, false)], now)
            .await
            .unwrap();
        let (_, lease) = take(&mut pool, now).await.unwrap().unwrap();
        assert!(take(&mut pool, now).await.unwrap().is_none());
        drop(lease);
        drop(pool);
        let mut pool = DurableCandidates::open(path, false, 1).await.unwrap();
        let (p, lease) = take(&mut pool, now).await.unwrap().unwrap();
        assert_eq!(p.port, 1);
        lease.finish(true, false);
        drop(lease);
        pool.reap(now).await.unwrap();
        let grade = pool
            .run(|c| {
                c.query_row("SELECT high,failures FROM peers WHERE port=1", [], |r| {
                    Ok((r.get::<_, bool>(0)?, r.get::<_, u8>(1)?))
                })
            })
            .await
            .unwrap();
        assert_eq!(grade, (true, 0));
    }
    #[tokio::test]
    async fn scope_removal_and_private_open_never_restore_old_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let now = Instant::now();
        let mut pool = DurableCandidates::open(path.clone(), false, 2)
            .await
            .unwrap();
        pool.insert_batch(vec![(peer(1), false, false), (peer(2), false, false)], now)
            .await
            .unwrap();
        pool.restrict(Some(HashSet::from([("127.0.0.1".into(), 2)])))
            .await
            .unwrap();
        assert_eq!(take(&mut pool, now).await.unwrap().unwrap().0.port, 2);
        drop(pool);
        let mut pool = DurableCandidates::open(path, true, 2).await.unwrap();
        assert!(take(&mut pool, now).await.unwrap().is_none());
    }
    #[tokio::test]
    async fn handshake_backoff_neutral_cancellation_and_supply_reset() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = DurableCandidates::open(dir.path().join("queue.sqlite"), false, 1)
            .await
            .unwrap();
        let mut now = Instant::now();
        pool.insert_batch(vec![(peer(1), true, false)], now)
            .await
            .unwrap();
        for delay in [30, 60, 120, 240, 480, 600] {
            let (_, lease) = take(&mut pool, now).await.unwrap().unwrap();
            lease.handshake_completed();
            drop(lease);
            pool.reap(now).await.unwrap();
            // The late connector result cannot count the same attempt twice.
            pool.failed(&peer(1), now, None).await.unwrap();
            assert!(
                !pool
                    .has_ready(now + Duration::from_secs(delay - 1))
                    .await
                    .unwrap()
            );
            now += Duration::from_secs(delay);
        }
        let (_, lease) = take(&mut pool, now).await.unwrap().unwrap();
        lease.finish(false, true);
        drop(lease);
        pool.reap(now).await.unwrap();
        now += Duration::from_secs(30);
        let (_, lease) = take(&mut pool, now).await.unwrap().unwrap();
        lease.finish(true, false);
        drop(lease);
        pool.reap(now).await.unwrap();
        now += Duration::from_secs(30);
        let (_, lease) = take(&mut pool, now).await.unwrap().unwrap();
        lease.finish(false, false);
        drop(lease);
        pool.reap(now).await.unwrap();
        assert!(!pool.has_ready(now + Duration::from_secs(29)).await.unwrap());
        assert!(pool.has_ready(now + Duration::from_secs(30)).await.unwrap());
    }

    #[tokio::test]
    async fn live_endpoint_never_repeats_and_static_fast_retry_does_not_starve_low_group() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = DurableCandidates::open(dir.path().join("queue.sqlite"), false, 2)
            .await
            .unwrap();
        let now = Instant::now();
        pool.insert_batch(
            vec![
                (peer(1), false, true),
                (peer(2), false, false),
                (peer(3), false, false),
            ],
            now,
        )
        .await
        .unwrap();
        pool.set_fast_static().await.unwrap();
        let (p, l) = take(&mut pool, now).await.unwrap().unwrap();
        assert_eq!(p.port, 1);
        let (p, low) = take(&mut pool, now).await.unwrap().unwrap();
        assert_eq!(p.port, 2);
        l.finish(false, false);
        drop(l);
        assert_eq!(take(&mut pool, now).await.unwrap().unwrap().0.port, 1);
        assert_eq!(
            take(&mut pool, now + Duration::from_secs(30))
                .await
                .unwrap()
                .unwrap()
                .0
                .port,
            3
        );
        drop(low);
    }

    #[tokio::test]
    async fn completion_persists_after_pool_drop_and_database_has_single_owner() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let mut pool = DurableCandidates::open(path.clone(), false, 1)
            .await
            .unwrap();
        let now = Instant::now();
        pool.insert_batch(vec![(peer(1), false, false)], now)
            .await
            .unwrap();
        let (_, lease) = take(&mut pool, now).await.unwrap().unwrap();
        drop(pool);
        assert!(
            DurableCandidates::open(path.clone(), false, 1)
                .await
                .is_err()
        );
        lease.finish(true, false);
        lease.persist().await.unwrap();
        drop(lease);
        let pool = DurableCandidates::open(path, false, 1).await.unwrap();
        let grade = pool
            .run(|c| {
                c.query_row("SELECT high,failures,pass FROM peers", [], |r| {
                    Ok((
                        r.get::<_, bool>(0)?,
                        r.get::<_, u8>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                })
            })
            .await
            .unwrap();
        assert_eq!(grade, (true, 0, 0));
    }

    #[tokio::test]
    async fn static_configuration_changes_do_not_reset_failure_history_or_keep_fixed_status() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let mut pool = DurableCandidates::open(path.clone(), false, 1)
            .await
            .unwrap();
        let now = Instant::now();
        pool.insert_batch(vec![(peer(1), false, true)], now)
            .await
            .unwrap();
        pool.failed(&peer(1), now, None).await.unwrap();
        drop(pool);
        let pool = DurableCandidates::open(path, false, 1).await.unwrap();
        pool.configure_static(HashSet::new()).await.unwrap();
        let status = pool
            .run(|c| {
                c.query_row("SELECT fixed,failures FROM peers", [], |r| {
                    Ok((r.get::<_, bool>(0)?, r.get::<_, u8>(1)?))
                })
            })
            .await
            .unwrap();
        assert_eq!(status, (false, 1));
    }

    #[tokio::test]
    async fn dropped_connect_lease_waits_for_result_before_endpoint_can_be_reused() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = DurableCandidates::open(dir.path().join("queue.sqlite"), false, 1)
            .await
            .unwrap();
        let now = Instant::now();
        pool.insert_batch(vec![(peer(1), false, true)], now)
            .await
            .unwrap();
        pool.set_fast_static().await.unwrap();
        let (_, lease) = pool.take_ready(now).await.unwrap().unwrap();
        drop(lease);
        pool.reap(now).await.unwrap();
        assert!(
            pool.take_ready(now + Duration::from_secs(1000))
                .await
                .unwrap()
                .is_none()
        );
        pool.failed(&peer(1), now, Some(Duration::ZERO))
            .await
            .unwrap();
        let (_, lease) = pool.take_ready(now).await.unwrap().unwrap();
        drop(lease);
        pool.cancel_connecting();
        pool.reap(now).await.unwrap();
        let count = pool
            .run(|c| c.query_row("SELECT failures FROM peers", [], |r| r.get::<_, u8>(0)))
            .await
            .unwrap();
        assert_eq!(count, 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn storage_is_owner_only_and_rejects_symlink_database_and_journal() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let pool = DurableCandidates::open(path.clone(), false, 1)
            .await
            .unwrap();
        drop(pool);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let link = dir.path().join("link.sqlite");
        symlink(&path, &link).unwrap();
        assert!(DurableCandidates::open(link, false, 1).await.is_err());
        symlink(&path, path.with_extension("sqlite-journal")).unwrap();
        assert!(DurableCandidates::open(path, false, 1).await.is_err());
    }

    #[tokio::test]
    async fn new_private_scope_requires_fresh_identity_without_losing_retry_progress() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = DurableCandidates::open(dir.path().join("queue.sqlite"), true, 1)
            .await
            .unwrap();
        let now = Instant::now();
        let mut old = peer(1);
        old.peer_id = Some([7; 20]);
        pool.insert_batch(vec![(old, false, false)], now)
            .await
            .unwrap();
        pool.failed(&peer(1), now, None).await.unwrap();
        pool.restrict(Some(HashSet::new())).await.unwrap();
        pool.restrict(Some(HashSet::from([("127.0.0.1".into(), 1)])))
            .await
            .unwrap();
        assert!(!pool.has_ready(now + Duration::from_secs(30)).await.unwrap());
        pool.insert_batch(vec![(peer(1), false, false)], now)
            .await
            .unwrap();
        assert!(!pool.has_ready(now + Duration::from_secs(29)).await.unwrap());
        let (p, lease) = take(&mut pool, now + Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(p.peer_id, None);
        lease.finish(false, false);
        drop(lease);
        pool.reap(now + Duration::from_secs(30)).await.unwrap();
        assert!(!pool.has_ready(now + Duration::from_secs(89)).await.unwrap());
        assert!(pool.has_ready(now + Duration::from_secs(90)).await.unwrap());
    }
}

#[derive(Clone)]
pub(super) struct Completion {
    db: Arc<Mutex<(Connection, std::fs::File)>>,
    id: i64,
    clock: Instant,
    epoch: i64,
}
impl Completion {
    pub(super) async fn save(&self, outcome: u8) -> Result<(), String> {
        // Persist before releasing the session, including normal shutdown. No torrent lock is held.
        let owner = DurableCandidates {
            db: Arc::clone(&self.db),
            active: BTreeMap::new(),
            capacity: 1,
            clock: self.clock,
            epoch: self.epoch,
        };
        owner
            .feedback(self.id, outcome, Instant::now(), None, false)
            .await
    }
}

struct Active {
    id: i64,
    lease: Arc<PeerAttempt>,
    connecting: bool,
}
pub(crate) struct DurableCandidates {
    db: Arc<Mutex<(Connection, std::fs::File)>>,
    active: BTreeMap<(String, u16), Active>,
    capacity: usize,
    clock: Instant,
    epoch: i64,
}
impl DurableCandidates {
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, String> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let mut db = db
                .lock()
                .map_err(|_| "peer traversal database lock poisoned".to_string())?;
            f(&mut db.0).map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| e.to_string())?
    }
    pub(crate) async fn open(
        path: PathBuf,
        private: bool,
        capacity: usize,
    ) -> Result<Self, String> {
        let db=tokio::task::spawn_blocking(move || -> Result<_,String> {
            let parent=path.parent().ok_or("missing peer traversal directory")?;
            let mut builder=std::fs::DirBuilder::new();builder.recursive(true);
            #[cfg(unix)] {use std::os::unix::fs::DirBuilderExt;builder.mode(0o700);}
            builder.create(parent).map_err(|e|e.to_string())?;
            if std::fs::symlink_metadata(parent).map_err(|e|e.to_string())?.file_type().is_symlink() { return Err("peer traversal directory is a symlink".into()); }
            let lock_path=path.with_extension("sqlite-lock");
            for candidate in [lock_path.clone(),path.clone(),path.with_extension("sqlite-journal"),path.with_extension("sqlite-wal"),path.with_extension("sqlite-shm")] {
                match std::fs::symlink_metadata(candidate) {
                    Ok(m) if !m.is_file() || m.file_type().is_symlink()=>return Err("peer traversal database must be a regular file".into()),
                    Ok(_)=>{},Err(e) if e.kind()==std::io::ErrorKind::NotFound=>{},Err(e)=>return Err(e.to_string())
                }
            }
            let mut opts=std::fs::OpenOptions::new();opts.read(true).write(true).create(true);
            #[cfg(unix)] {use std::os::unix::fs::OpenOptionsExt;opts.mode(0o600);}
            let database_file=opts.open(&path).map_err(|e|e.to_string())?;
            #[cfg(unix)] {use std::os::unix::fs::PermissionsExt;database_file.set_permissions(std::fs::Permissions::from_mode(0o600)).map_err(|e|e.to_string())?;}
            let file=opts.open(lock_path).map_err(|e|e.to_string())?;
            file.try_lock().map_err(|e|format!("peer traversal already in use: {e}"))?;
            #[cfg(unix)] {use std::os::unix::fs::PermissionsExt;file.set_permissions(std::fs::Permissions::from_mode(0o600)).map_err(|e|e.to_string())?;}
            let c=Connection::open(path).map_err(|e|e.to_string())?;
            c.busy_timeout(Duration::from_secs(5)).map_err(|e|e.to_string())?;
            c.execute_batch("PRAGMA synchronous=FULL; PRAGMA cache_size=-1024;
                CREATE TABLE IF NOT EXISTS peers(id INTEGER PRIMARY KEY, host TEXT NOT NULL, port INTEGER NOT NULL, identity BLOB,
                    high INTEGER NOT NULL DEFAULT 0, fixed INTEGER NOT NULL DEFAULT 0, failures INTEGER NOT NULL DEFAULT 0,
                    pass INTEGER NOT NULL DEFAULT 0, due INTEGER NOT NULL DEFAULT 0, busy INTEGER NOT NULL DEFAULT 0,
                    recorded INTEGER NOT NULL DEFAULT 0, enabled INTEGER NOT NULL DEFAULT 1, fast INTEGER NOT NULL DEFAULT 0, UNIQUE(host,port));
                CREATE INDEX IF NOT EXISTS traversal ON peers(enabled,busy,high,pass,id);
                CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY CHECK(id=1), prefer_high INTEGER NOT NULL);
                INSERT OR IGNORE INTO state VALUES(1,1);
                UPDATE peers SET busy=0, identity=NULL;").map_err(|e|e.to_string())?;
            // Private candidates must be validated by the current tracker scope before reuse.
            if private {c.execute_batch("UPDATE peers SET enabled=0;").map_err(|e|e.to_string())?;}
            Ok((c,file))
        }).await.map_err(|e|e.to_string())??;
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
            active: BTreeMap::new(),
            capacity: capacity.clamp(1, MAX_PEER_CANDIDATES),
            clock: Instant::now(),
            epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .min(i64::MAX as u128) as i64,
        })
    }
    fn time(&self, now: Instant) -> i64 {
        self.epoch.saturating_add(
            now.saturating_duration_since(self.clock)
                .as_millis()
                .min(i64::MAX as u128) as i64,
        )
    }
    /// Seed priority only at first insertion. Rediscovery never resets traversal or failures.
    pub(crate) async fn insert_batch(
        &mut self,
        peers: Vec<(PeerInfo, bool, bool)>,
        now: Instant,
    ) -> Result<(), String> {
        let due = self.time(now);
        self.run(move |c|{
            let tx=c.transaction()?;
            for (p,high,fixed) in peers {
                if p.ip.is_empty() || p.ip.contains('\0') || !crate::magnet::is_usable_magnet_peer(&p) {continue;}
                tx.execute("INSERT INTO peers(host,port,identity,high,fixed,due) VALUES(?,?,?,?,?,?) ON CONFLICT(host,port) DO UPDATE SET enabled=1, high=CASE WHEN excluded.fixed THEN 1 ELSE peers.high END, fixed=MAX(peers.fixed,excluded.fixed),identity=CASE WHEN peers.enabled=0 THEN excluded.identity ELSE COALESCE(excluded.identity,peers.identity) END",params![p.ip,p.port,p.peer_id.map(|id|id.to_vec()),high||fixed,fixed,due])?;
            }
            tx.commit()
        }).await
    }
    pub(crate) async fn configure_static(
        &self,
        endpoints: HashSet<(String, u16)>,
    ) -> Result<(), String> {
        self.run(move |c| {
            let tx = c.transaction()?;
            tx.execute("UPDATE peers SET fixed=0,fast=0", [])?;
            for (host, port) in endpoints {
                tx.execute(
                    "UPDATE peers SET fixed=1,high=1 WHERE host=? AND port=?",
                    params![host, port],
                )?;
            }
            tx.commit()
        })
        .await
    }
    pub(crate) async fn set_fast_static(&self) -> Result<(), String> {
        self.run(|c| {
            c.execute("UPDATE peers SET fast=1 WHERE fixed=1", [])
                .map(|_| ())
        })
        .await
    }
    pub(crate) async fn restrict(
        &self,
        allowed: Option<HashSet<(String, u16)>>,
    ) -> Result<(), String> {
        let Some(allowed) = allowed else {
            return Ok(());
        };
        self.run(move |c| {
            let tx = c.transaction()?;
            tx.execute_batch("CREATE TEMP TABLE IF NOT EXISTS allowed_peers(host TEXT, port INTEGER, PRIMARY KEY(host,port)); DELETE FROM allowed_peers;")?;
            for (host, port) in allowed {
                tx.execute(
                    "INSERT INTO allowed_peers VALUES(?,?)",
                    params![host, port],
                )?;
            }
            // Revocation never implicitly revives an old row. A fresh tracker
            // batch must supply its current identity before it becomes eligible.
            tx.execute("UPDATE peers SET enabled=0 WHERE NOT EXISTS(SELECT 1 FROM allowed_peers a WHERE a.host=peers.host AND a.port=peers.port)", [])?;
            tx.commit()
        })
        .await
    }
    async fn feedback(
        &self,
        id: i64,
        outcome: u8,
        now: Instant,
        override_delay: Option<Duration>,
        release: bool,
    ) -> Result<(), String> {
        let time = self.time(now);
        self.run(move |c|{
            let tx=c.transaction()?;
            let row=tx.query_row("SELECT high,fixed,failures,fast,recorded FROM peers WHERE id=?",[id],|r|Ok((r.get::<_,bool>(0)?,r.get::<_,bool>(1)?,r.get::<_,u8>(2)?,r.get::<_,bool>(3)?,r.get::<_,bool>(4)?))).optional()?;
            if let Some((old_high,fixed,old_failures,fast,recorded))=row {
                if recorded {
                    if release { tx.execute("UPDATE peers SET busy=0 WHERE id=?",[id])?; }
                    return tx.commit();
                }
                let failure=outcome==PeerAttempt::NO_PAYLOAD;
                let supplied=outcome==PeerAttempt::SUPPLIED;
                let failures=if supplied {0} else {old_failures.saturating_add(u8::from(failure))};
                let high=fixed || supplied || (old_high && failures<5);
                let delay=override_delay.unwrap_or_else(||if fast {Duration::ZERO} else if failure {failure_delay(failures)} else {Duration::from_secs(30)});
                let due=time.saturating_add(delay.as_millis() as i64);
                tracing::debug!(traversal_row=id,high_priority=high,static_peer=fixed,failures,supplied_payload=supplied,retry_after_seconds=delay.as_secs(),"persisting peer attempt outcome");
                tx.execute("UPDATE peers SET high=?,failures=?,due=?,busy=CASE WHEN ? THEN 0 ELSE busy END,recorded=?,pass=CASE WHEN high!=? THEN COALESCE((SELECT MIN(pass) FROM peers WHERE high=? AND enabled=1),0) ELSE pass+? END WHERE id=?",params![high,failures,due,release,outcome!=PeerAttempt::PENDING,high,high,failure||supplied,id])?;
            }
            tx.commit()
        }).await
    }
    // Do not recycle a lease before its JoinSet result has been consumed: a late
    // result for an old connection must never fail a newer attempt at this endpoint.
    pub(crate) fn connected(&mut self, peer: &PeerInfo) {
        if let Some(active) = self.active.get_mut(&(peer.ip.clone(), peer.port)) {
            active.connecting = false;
        }
    }
    pub(crate) fn cancel_connecting(&mut self) {
        for active in self.active.values_mut().filter(|a| a.connecting) {
            active.connecting = false;
            let _ = active.lease.0.compare_exchange(
                PeerAttempt::PENDING,
                PeerAttempt::NEUTRAL,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
    pub(crate) async fn reap(&mut self, now: Instant) -> Result<(), String> {
        let released: Vec<_> = self
            .active
            .iter()
            .filter(|(_, a)| !a.connecting && Arc::strong_count(&a.lease) == 1)
            .map(|(k, a)| (k.clone(), a.id, a.lease.0.load(Ordering::Acquire)))
            .collect();
        for (k, id, outcome) in released {
            self.feedback(id, outcome, now, None, true).await?;
            self.active.remove(&k);
        }
        Ok(())
    }
    pub(crate) async fn failed(
        &mut self,
        peer: &PeerInfo,
        now: Instant,
        delay: Option<Duration>,
    ) -> Result<(), String> {
        let k = (peer.ip.clone(), peer.port);
        let lookup = k.clone();
        let id = self
            .run(move |c| {
                c.query_row(
                    "SELECT id FROM peers WHERE host=? AND port=?",
                    params![lookup.0, lookup.1],
                    |r| r.get::<_, i64>(0),
                )
                .optional()
            })
            .await?;
        if let Some(id) = id {
            self.feedback(id, PeerAttempt::NO_PAYLOAD, now, delay, true)
                .await?;
        }
        self.active.remove(&k);
        Ok(())
    }
    pub(crate) async fn has_ready(&self, now: Instant) -> Result<bool, String> {
        if self.active.len() >= self.capacity {
            return Ok(false);
        }
        let time = self.time(now);
        self.run(move |c|c.query_row("SELECT EXISTS(SELECT 1 FROM peers p WHERE enabled=1 AND busy=0 AND due<=? AND pass=(SELECT MIN(pass) FROM peers WHERE enabled=1 AND busy=0 AND high=p.high))",[time],|r|r.get(0))).await
    }
    pub(crate) async fn take_ready(
        &mut self,
        now: Instant,
    ) -> Result<Option<(PeerInfo, Arc<PeerAttempt>)>, String> {
        self.reap(now).await?;
        if self.active.len() >= self.capacity {
            return Ok(None);
        }
        let time = self.time(now);
        let selected=self.run(move |c|{
            let tx=c.transaction()?;
            let prefer:bool=tx.query_row("SELECT prefer_high FROM state WHERE id=1",[],|r|r.get(0))?;
            let mut selected=None;
            for high in [prefer,!prefer] {
                let row=tx.query_row("SELECT id,host,port,identity FROM peers WHERE enabled=1 AND busy=0 AND high=? AND pass=(SELECT MIN(pass) FROM peers WHERE enabled=1 AND busy=0 AND high=?) AND due<=? ORDER BY id LIMIT 1",params![high,high,time],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,u16>(2)?,r.get::<_,Option<Vec<u8>>>(3)?))).optional()?;
                if let Some((id,ip,port,identity))=row {
                    tx.execute("UPDATE peers SET busy=1,recorded=0 WHERE id=?",[id])?;
                    tx.execute("UPDATE state SET prefer_high=? WHERE id=1",[!high])?;
                    selected=Some((id,PeerInfo{ip,port,peer_id:identity.and_then(|p|p.try_into().ok())},high));break;
                }
            }
            tx.commit()?;Ok(selected)
        }).await?;
        Ok(selected.map(|(id, p, high)| {
            tracing::debug!(peer_ip=%p.ip,peer_port=p.port,high_priority=high,traversal_row=id,"dispatching persisted peer candidate");
            let lease = Arc::new(PeerAttempt::default());
            lease.attach(Completion {
                db: Arc::clone(&self.db),
                id,
                clock: self.clock,
                epoch: self.epoch,
            });
            self.active.insert(
                (p.ip.clone(), p.port),
                Active {
                    id,
                    lease: Arc::clone(&lease),
                    connecting: true,
                },
            );
            (p, lease)
        }))
    }
}
