//! Disk-backed metadata traversal. Network work is never performed inside a transaction.
use crate::tracker::response::PeerInfo;
use rusqlite::{Connection, OptionalExtension, params};
use std::path::PathBuf;

fn scope_extends(previous: &str, current: &str) -> bool {
    if previous == current {
        return true;
    }
    type Sources = (Vec<String>, Vec<String>);
    match (
        serde_json::from_str::<Sources>(previous),
        serde_json::from_str::<Sources>(current),
    ) {
        (Ok(old), Ok(new)) => {
            old.0.iter().all(|x| new.0.contains(x)) && old.1.iter().all(|x| new.1.contains(x))
        }
        _ => false,
    }
}

#[derive(Clone)]
pub(super) struct Sweep {
    path: PathBuf,
}
impl Sweep {
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let mut connection = Connection::open(path).map_err(|e| e.to_string())?;
            connection
                .busy_timeout(std::time::Duration::from_secs(5))
                .map_err(|e| e.to_string())?;
            f(&mut connection)
        })
        .await
        .map_err(|e| e.to_string())?
    }
    pub async fn open(
        path: PathBuf,
        trackers: Vec<String>,
        peers: Vec<PeerInfo>,
        scope: String,
    ) -> Result<Self, String> {
        let parent = path.parent().ok_or("missing sweep directory")?;
        let mut directory = tokio::fs::DirBuilder::new();
        directory.recursive(true);
        #[cfg(unix)]
        directory.mode(0o700);
        directory.create(parent).await.map_err(|e| e.to_string())?;
        // Refuse symlinks and pre-create the database with owner-only permissions.
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        match options.open(&path).await {
            Ok(_) => (),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let m = tokio::fs::symlink_metadata(&path)
                    .await
                    .map_err(|e| e.to_string())?;
                if !m.is_file() || m.file_type().is_symlink() {
                    return Err("invalid sweep database file".into());
                }
            }
            Err(e) => return Err(e.to_string()),
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                .await
                .map_err(|e| e.to_string())?;
        }
        let store = Self { path };
        store.run(move |c| {
            c.execute_batch("PRAGMA synchronous=FULL; CREATE TABLE IF NOT EXISTS trackers (id INTEGER PRIMARY KEY, url TEXT UNIQUE NOT NULL, done INTEGER NOT NULL DEFAULT 0); CREATE TABLE IF NOT EXISTS peers (id INTEGER PRIMARY KEY, host TEXT NOT NULL, port INTEGER NOT NULL, origin TEXT, identity BLOB, done INTEGER NOT NULL DEFAULT 0, UNIQUE(host,port)); CREATE TABLE IF NOT EXISTS cycle (id INTEGER PRIMARY KEY CHECK(id=1), complete INTEGER NOT NULL); INSERT OR IGNORE INTO cycle VALUES(1,0); CREATE TABLE IF NOT EXISTS scope (value TEXT);").map_err(|e|e.to_string())?;
            let columns=c.prepare("PRAGMA table_info(peers)").map_err(|e|e.to_string())?.query_map([],|r|r.get::<_,String>(1)).map_err(|e|e.to_string())?.collect::<Result<Vec<_>,_>>().map_err(|e|e.to_string())?;
            for column in ["high_priority","fixed_high","failures","priority_initialized"] {
                if !columns.iter().any(|c|c==column) {c.execute_batch(&format!("ALTER TABLE peers ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0")).map_err(|e|e.to_string())?;}
            }
            let tx=c.transaction().map_err(|e|e.to_string())?;
            let previous:Option<String>=tx.query_row("SELECT value FROM scope",[],|r|r.get(0)).optional().map_err(|e|e.to_string())?;
            if previous.as_deref().is_none_or(|old|!scope_extends(old,&scope)) {
                tx.execute_batch("DELETE FROM trackers; DELETE FROM peers; DELETE FROM scope; UPDATE cycle SET complete=0;").map_err(|e|e.to_string())?;
            }
            tx.execute("DELETE FROM scope",[]).map_err(|e|e.to_string())?;
            tx.execute("INSERT INTO scope VALUES(?)",[scope]).map_err(|e|e.to_string())?;
            // Reset only at the next invocation after a complete unsuccessful sweep.
            let complete: bool=tx.query_row("SELECT complete FROM cycle WHERE id=1",[],|r|r.get(0)).map_err(|e|e.to_string())?;
            if complete { tx.execute_batch("UPDATE trackers SET done=0; UPDATE peers SET done=0, identity=CASE WHEN origin IS NULL THEN identity ELSE NULL END; UPDATE cycle SET complete=0;").map_err(|e|e.to_string())?; }
            // Refresh an exhausted high-priority pass at a round boundary while
            // low-priority traversal continues from its saved position.
            if !complete { tx.execute_batch("UPDATE peers SET done=0 WHERE high_priority=1 AND NOT EXISTS(SELECT 1 FROM peers WHERE high_priority=1 AND done=0) AND EXISTS(SELECT 1 FROM peers WHERE high_priority=0 AND done=0);").map_err(|e|e.to_string())?; }
            for url in trackers { tx.execute("INSERT OR IGNORE INTO trackers(url) VALUES(?)",[url]).map_err(|e|e.to_string())?; }
            for peer in peers { tx.execute("INSERT OR IGNORE INTO peers(host,port,identity) VALUES(?,?,?)",params![peer.ip,peer.port,peer.peer_id.map(|p|p.to_vec())]).map_err(|e|e.to_string())?; }
            tx.commit().map_err(|e|e.to_string())
        }).await?;
        Ok(store)
    }
    pub async fn configure_priorities(
        &self,
        static_peers: Vec<(String, u16)>,
        suppliers: Vec<(String, u16)>,
    ) -> Result<(), String> {
        self.run(move |c| {
            let tx=c.transaction().map_err(|e|e.to_string())?;
            for (ip,port) in suppliers {tx.execute("UPDATE peers SET high_priority=1 WHERE host=? AND port=? AND priority_initialized=0",params![ip,port]).map_err(|e|e.to_string())?;}
            for (ip,port) in static_peers {tx.execute("UPDATE peers SET high_priority=1,fixed_high=1 WHERE host=? AND port=?",params![ip,port]).map_err(|e|e.to_string())?;}
            tx.execute("UPDATE peers SET priority_initialized=1",[]).map_err(|e|e.to_string())?;
            tx.commit().map_err(|e|e.to_string())
        }).await
    }
    #[cfg(test)]
    pub async fn peers(&self) -> Result<Vec<(i64, PeerInfo, Option<String>)>, String> {
        self.available_peers(Vec::new(), 8, 0).await
    }
    /// Exclude this invocation's in-flight claims without advancing durable state.
    pub async fn available_peers(
        &self,
        excluded: Vec<i64>,
        limit: usize,
        priority_turn: usize,
    ) -> Result<Vec<(i64, PeerInfo, Option<String>)>, String> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.run(move |c| {
            let mut groups=Vec::new();
            for high in [true,false] {
                let mut stmt=c.prepare("SELECT id,host,port,origin,identity FROM peers WHERE done=0 AND high_priority=? ORDER BY id LIMIT 16").map_err(|e|e.to_string())?;
                let rows=stmt.query_map([high],|r| {
                    let identity:Option<Vec<u8>>=r.get(4)?;
                    let peer_id=identity.map(|v|v.try_into().map_err(|_|rusqlite::Error::InvalidQuery)).transpose()?;
                    Ok((r.get(0)?,PeerInfo{peer_id,ip:r.get(1)?,port:r.get(2)?},r.get(3)?))
                }).map_err(|e|e.to_string())?.collect::<Result<Vec<_>,_>>().map_err(|e|e.to_string())?;
                groups.push(rows.into_iter().filter(|(id, _, _)| !excluded.contains(id)).collect::<std::collections::VecDeque<_>>());
            }
            let mut result=Vec::new();
            for slot in 0..limit.min(8) {
                let preferred=(priority_turn+slot)%2;
                if let Some(p)=groups[preferred].pop_front().or_else(||groups[1-preferred].pop_front()) {result.push(p);}
            }
            Ok(result)
        }).await
    }
    pub async fn supplied(&self, id: i64) -> Result<(), String> {
        self.run(move |c| {
            c.execute(
                "UPDATE peers SET high_priority=1,failures=0,done=1 WHERE id=?",
                [id],
            )
            .map(|_| ())
            .map_err(|e| e.to_string())
        })
        .await
    }
    #[cfg(test)]
    pub async fn peer(&self) -> Result<Option<(i64, PeerInfo, Option<String>)>, String> {
        Ok(self.peers().await?.into_iter().next())
    }
    pub async fn finish_peer(&self, id: i64) -> Result<(), String> {
        self.run(move |c| {
            c.execute("UPDATE peers SET done=1,failures=failures+1,high_priority=CASE WHEN fixed_high=1 THEN 1 WHEN failures+1>=5 THEN 0 ELSE high_priority END WHERE id=? AND done=0", [id])
                .map(|_| ())
                .map_err(|e| e.to_string())
        })
        .await
    }
    pub async fn tracker(&self) -> Result<Option<(i64, String)>, String> {
        self.run(|c| {
            c.query_row(
                "SELECT id,url FROM trackers WHERE done=0 ORDER BY id LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| e.to_string())
        })
        .await
    }
    pub async fn finish_tracker(
        &self,
        id: i64,
        url: String,
        peers: Vec<PeerInfo>,
    ) -> Result<(), String> {
        self.run(move |c| {
            let tx = c.transaction().map_err(|e| e.to_string())?;
            for p in peers {
                tx.execute(
                    "INSERT OR IGNORE INTO peers(host,port,origin,identity) VALUES(?,?,?,?)",
                    params![p.ip, p.port, url, p.peer_id.map(|p| p.to_vec())],
                )
                .map_err(|e| e.to_string())?;
            }
            tx.execute("UPDATE trackers SET done=1 WHERE id=?", [id])
                .map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())
        })
        .await
    }
    pub async fn complete(&self) -> Result<(), String> {
        self.run(|c| c.execute("UPDATE cycle SET complete=1 WHERE NOT EXISTS(SELECT 1 FROM trackers WHERE done=0) AND NOT EXISTS(SELECT 1 FROM peers WHERE done=0)",[]).map(|_|()).map_err(|e|e.to_string())).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn p(port: u16) -> PeerInfo {
        PeerInfo {
            peer_id: None,
            ip: "127.0.0.1".into(),
            port,
        }
    }
    #[tokio::test]
    async fn resumes_after_restart_and_restarts_only_after_exhaustion() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sweep.db");
        let s = Sweep::open(
            path.clone(),
            vec!["a".into(), "b".into()],
            vec![p(1)],
            "same".into(),
        )
        .await
        .unwrap();
        let (id, _, _) = s.peer().await.unwrap().unwrap();
        s.finish_peer(id).await.unwrap();
        let (id, url) = s.tracker().await.unwrap().unwrap();
        s.finish_tracker(id, url, vec![p(1), p(2)]).await.unwrap();
        drop(s);
        let s = Sweep::open(
            path.clone(),
            vec!["a".into(), "b".into()],
            vec![p(1)],
            "same".into(),
        )
        .await
        .unwrap();
        let (id, peer, _) = s.peer().await.unwrap().unwrap();
        assert_eq!(peer.port, 2);
        // Reading is not claiming: cancellation leaves the same item pending.
        assert_eq!(s.peer().await.unwrap().unwrap().0, id);
        s.finish_peer(id).await.unwrap();
        let (id, url) = s.tracker().await.unwrap().unwrap();
        assert_eq!(url, "b");
        s.finish_tracker(id, url, vec![]).await.unwrap();
        s.complete().await.unwrap();
        drop(s);
        let s = Sweep::open(path, vec![], vec![], "same".into())
            .await
            .unwrap();
        assert_eq!(s.peer().await.unwrap().unwrap().1.port, 1);
        assert_eq!(s.tracker().await.unwrap().unwrap().1, "a");
    }
    #[test]
    fn adding_sources_preserves_progress_but_removing_sources_invalidates_it() {
        assert!(scope_extends(
            r#"[["a"],["peer1"]]"#,
            r#"[["a","b"],["peer1","peer2"]]"#
        ));
        assert!(!scope_extends(
            r#"[["a","b"],["peer1"]]"#,
            r#"[["b"],["peer1"]]"#
        ));
    }
    #[tokio::test]
    async fn scope_change_discards_old_sources_and_identity_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sweep.db");
        let mut peer = p(9);
        peer.peer_id = Some([7; 20]);
        let s = Sweep::open(
            path.clone(),
            vec!["old".into()],
            vec![peer],
            "old-scope".into(),
        )
        .await
        .unwrap();
        assert_eq!(s.peer().await.unwrap().unwrap().1.peer_id, Some([7; 20]));
        drop(s);
        let s = Sweep::open(path, vec!["new".into()], vec![], "new-scope".into())
            .await
            .unwrap();
        assert!(s.peer().await.unwrap().is_none());
        assert_eq!(s.tracker().await.unwrap().unwrap().1, "new");
    }
    #[tokio::test]
    async fn duplicate_discovery_preserves_progress_and_batches_are_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sweep.db");
        let s = Sweep::open(
            path.clone(),
            vec!["a".into()],
            (1..=20).map(p).collect(),
            "same".into(),
        )
        .await
        .unwrap();
        let batch = s.peers().await.unwrap();
        assert_eq!(batch.len(), 8);
        for (id, _, _) in batch {
            s.finish_peer(id).await.unwrap();
        }
        let (id, url) = s.tracker().await.unwrap().unwrap();
        s.finish_tracker(id, url, (1..=21).map(p).collect())
            .await
            .unwrap();
        s.complete().await.unwrap(); // Cannot reset while any peer remains unfinished.
        let s = Sweep::open(path, vec!["a".into()], vec![p(1)], "same".into())
            .await
            .unwrap();
        assert_eq!(s.peer().await.unwrap().unwrap().1.port, 9);
    }
    #[tokio::test]
    async fn mixed_priority_batches_and_five_failure_demotion_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sweep.db");
        let s = Sweep::open(
            path.clone(),
            vec![],
            (1..=12).map(p).collect(),
            "same".into(),
        )
        .await
        .unwrap();
        s.configure_priorities(
            vec![("127.0.0.1".into(), 1)],
            (2..=4).map(|port| ("127.0.0.1".into(), port)).collect(),
        )
        .await
        .unwrap();
        assert_eq!(
            s.peers()
                .await
                .unwrap()
                .iter()
                .map(|(_, p, _)| p.port)
                .collect::<Vec<_>>(),
            vec![1, 5, 2, 6, 3, 7, 4, 8]
        );
        let id = s
            .run(|c| {
                c.query_row("SELECT id FROM peers WHERE port=2", [], |r| {
                    r.get::<_, i64>(0)
                })
                .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        for _ in 0..5 {
            s.run(|c| {
                c.execute("UPDATE peers SET done=0", [])
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
            s.finish_peer(id).await.unwrap();
            s.finish_peer(id).await.unwrap(); // Duplicate feedback must not count twice.
            s.finish_peer(1).await.unwrap();
        }
        drop(s);
        let s = Sweep::open(path, vec![], vec![], "same".into())
            .await
            .unwrap();
        s.configure_priorities(vec![("127.0.0.1".into(), 1)], vec![("127.0.0.1".into(), 2)])
            .await
            .unwrap();
        let priority: i64 = s
            .run(move |c| {
                c.query_row("SELECT high_priority FROM peers WHERE id=?", [id], |r| {
                    r.get(0)
                })
                .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert_eq!(priority, 0);
        let fixed: i64 = s
            .run(|c| {
                c.query_row("SELECT high_priority FROM peers WHERE port=1", [], |r| {
                    r.get(0)
                })
                .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert_eq!(fixed, 1);
        s.supplied(id).await.unwrap();
        let failures: i64 = s
            .run(move |c| {
                c.query_row("SELECT failures FROM peers WHERE id=?", [id], |r| r.get(0))
                    .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert_eq!(failures, 0);
    }
    #[tokio::test]
    async fn old_traversal_schema_is_upgraded_without_losing_progress() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sweep.db");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch("CREATE TABLE peers(id INTEGER PRIMARY KEY,host TEXT NOT NULL,port INTEGER NOT NULL,origin TEXT,identity BLOB,done INTEGER NOT NULL DEFAULT 0,UNIQUE(host,port)); CREATE TABLE scope(value TEXT); INSERT INTO scope VALUES('same'); INSERT INTO peers(host,port,done) VALUES('127.0.0.1',1,1),('127.0.0.1',2,0);").unwrap();
        }
        let s = Sweep::open(path, vec![], vec![], "same".into())
            .await
            .unwrap();
        assert_eq!(s.peer().await.unwrap().unwrap().1.port, 2);
    }

    #[tokio::test]
    async fn more_than_cache_limit_is_preserved_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sweep.db");
        let s = Sweep::open(path, vec![], (1..=5000).map(p).collect(), "same".into())
            .await
            .unwrap();
        let count: i64 = s
            .run(|c| {
                c.query_row("SELECT count(*) FROM peers", [], |r| r.get(0))
                    .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert_eq!(count, 5000);
    }
}

#[cfg(test)]
mod pipeline_claim_tests {
    use super::*;
    #[tokio::test]
    async fn local_claims_do_not_advance_cursors_or_repeat_after_tracker_duplicates() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("claims.sqlite");
        let peer = |port| PeerInfo {
            peer_id: None,
            ip: "127.0.0.1".into(),
            port,
        };
        let store = Sweep::open(
            path.clone(),
            vec!["tracker".into()],
            (1..=20).map(peer).collect(),
            "claims".into(),
        )
        .await
        .unwrap();
        let held = store.available_peers(vec![], 8, 0).await.unwrap();
        let ids: Vec<_> = held.iter().map(|(id, _, _)| *id).collect();
        let (tracker, url) = store.tracker().await.unwrap().unwrap();
        store
            .finish_tracker(tracker, url, (1..=21).map(peer).collect())
            .await
            .unwrap();
        let replenished = store.available_peers(ids.clone(), 1, 0).await.unwrap();
        assert_eq!(replenished.len(), 1);
        assert_eq!(replenished[0].1.port, 9);
        assert!(!ids.contains(&replenished[0].0));
        store.finish_peer(held[3].0).await.unwrap();
        drop(store);
        let resumed = Sweep::open(path, vec![], vec![], "claims".into())
            .await
            .unwrap();
        let pending = resumed.peers().await.unwrap();
        assert_eq!(pending[0].0, held[0].0);
        assert!(!pending.iter().any(|(id, _, _)| *id == held[3].0));
        assert!(pending.iter().any(|(id, _, _)| *id == held[7].0));
    }
    #[tokio::test]
    async fn one_slot_refills_keep_priority_rotation_and_skip_all_eight_claims() {
        let directory = tempfile::tempdir().unwrap();
        let peers = (1..=24)
            .map(|port| PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".into(),
                port,
            })
            .collect();
        let store = Sweep::open(
            directory.path().join("priority.sqlite"),
            vec![],
            peers,
            "priority".into(),
        )
        .await
        .unwrap();
        store
            .configure_priorities(
                (1..=12).map(|port| ("127.0.0.1".into(), port)).collect(),
                vec![],
            )
            .await
            .unwrap();
        let mut claims = Vec::new();
        for turn in 0..8 {
            let item = store
                .available_peers(claims.clone(), 1, turn % 2)
                .await
                .unwrap()
                .remove(0);
            assert_eq!(
                item.1.port,
                if turn % 2 == 0 {
                    1 + turn as u16 / 2
                } else {
                    13 + turn as u16 / 2
                }
            );
            claims.push(item.0);
        }
        let next = store.available_peers(claims, 8, 0).await.unwrap();
        assert_eq!(next.len(), 8);
        assert_eq!(
            next.iter()
                .map(|(_, peer, _)| peer.port)
                .collect::<Vec<_>>(),
            vec![5, 17, 6, 18, 7, 19, 8, 20]
        );
    }
}
