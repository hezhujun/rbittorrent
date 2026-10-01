//! Real TCP with an independent reader and a bandwidth-limited response queue.
//! Uses actual wire Request/Piece framing, but not PeerSession/handshake/storage.
use super::model::{BLOCK, Controller, Policy, Recorder, ResultRow, Scenario, TIMEOUT_US};
use rbittorrent::peer::message::PeerMessage;
use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::Instant,
};

fn micros(start: Instant) -> u64 {
    start.elapsed().as_micros() as u64
}
fn data(id: usize) -> Vec<u8> {
    (0..BLOCK)
        .map(|i| ((id.wrapping_mul(37) + i) % 251) as u8)
        .collect()
}

pub async fn run(s: Scenario, policy: Policy, blocks: usize) -> Result<ResultRow, String> {
    if s.drop_all || s.drop_one || s.rate_step || s.name == "slow" {
        return Err("TCP matrix only allows low/medium/high/reqq8/jitter/read-pause".into());
    }
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .map_err(|e| e.to_string())?;
    let client = TcpStream::connect(listener.local_addr().map_err(|e| e.to_string())?)
        .await
        .map_err(|e| e.to_string())?;
    let (server, _) = listener.accept().await.map_err(|e| e.to_string())?;
    client.set_nodelay(true).map_err(|e| e.to_string())?;
    server.set_nodelay(true).map_err(|e| e.to_string())?;
    let origin = Instant::now();
    let (mut reader, mut writer) = server.into_split();
    let (tx, mut rx) = mpsc::channel::<(usize, u64)>(128);
    let read_task = tokio::spawn(async move {
        let mut seen = HashSet::new();
        for _ in 0..blocks {
            let message = PeerMessage::read_from(&mut reader, BLOCK * 2)
                .await
                .map_err(|e| e.to_string())?;
            match message {
                PeerMessage::Request {
                    piece_index: 0,
                    begin,
                    length,
                } if length as usize == BLOCK && (begin as usize).is_multiple_of(BLOCK) => {
                    let id = begin as usize / BLOCK;
                    if id >= blocks || !seen.insert(id) {
                        return Err("duplicate/out-of-range wire request".to_string());
                    }
                    tx.send((id, micros(origin)))
                        .await
                        .map_err(|e| e.to_string())?;
                }
                _ => return Err("unexpected wire request".into()),
            }
        }
        Ok::<_, String>(seen.len())
    });
    let seed_scenario = s.clone();
    let write_task = tokio::spawn(async move {
        let mut last_due = 0;
        let mut sent = 0;
        while let Some((id, received)) = rx.recv().await {
            last_due = seed_scenario.due(id, received, last_due);
            tokio::time::sleep_until(origin + Duration::from_micros(last_due)).await;
            PeerMessage::Piece {
                piece_index: 0,
                begin: (id * BLOCK) as u32,
                block: data(id),
            }
            .write_to(&mut writer)
            .await
            .map_err(|e| e.to_string())?;
            sent += 1;
        }
        Ok::<_, String>(sent)
    });
    let result = client_loop(client, s, policy, blocks, origin).await;
    if result.is_err() {
        read_task.abort();
        write_task.abort();
    }
    let read_result = read_task.await;
    let write_result = write_task.await;
    let row = result?;
    let read_count = read_result.map_err(|e| e.to_string())??;
    let write_count = write_result.map_err(|e| e.to_string())??;
    if read_count != blocks || write_count != blocks {
        return Err("wire request/response count mismatch".into());
    }
    Ok(row)
}

async fn client_loop(
    mut client: TcpStream,
    s: Scenario,
    policy: Policy,
    blocks: usize,
    origin: Instant,
) -> Result<ResultRow, String> {
    let mut c = Controller::new(policy);
    let mut r = Recorder::new(
        "tcp-controller-not-production-session",
        s.clone(),
        policy,
        blocks,
    );
    let mut pending = BTreeMap::<usize, u64>::new();
    let mut next = 0;
    loop {
        let target = c.target(micros(origin), s.reqq);
        while next < blocks && pending.len() < target {
            PeerMessage::Request {
                piece_index: 0,
                begin: (next * BLOCK) as u32,
                length: BLOCK as u32,
            }
            .write_to(&mut client)
            .await
            .map_err(|e| e.to_string())?;
            let now = micros(origin);
            pending.insert(next, now);
            c.sent(now);
            r.event(now, "request", next, pending.len(), target, None);
            next += 1;
        }
        if pending.is_empty() {
            return Ok(r.finish(micros(origin), false));
        }
        let oldest = pending.values().copied().min().unwrap();
        let deadline = origin + Duration::from_micros(oldest + TIMEOUT_US);
        let message =
            tokio::time::timeout_at(deadline, PeerMessage::read_from(&mut client, BLOCK * 2))
                .await
                .map_err(|_| "oldest request timed out")?
                .map_err(|e| e.to_string())?;
        let PeerMessage::Piece {
            piece_index: 0,
            begin,
            block,
        } = message
        else {
            return Err("unexpected supplier response".into());
        };
        if !(begin as usize).is_multiple_of(BLOCK) {
            return Err("unaligned response".into());
        }
        let id = begin as usize / BLOCK;
        let sent = pending
            .remove(&id)
            .ok_or("unsolicited/duplicate response")?;
        if block != data(id) {
            return Err("payload verification failed".into());
        }
        let now = micros(origin);
        c.accepted(now, sent);
        let target = c.target(now, s.reqq);
        r.event(now, "piece", id, pending.len(), target, Some(now - sent));
        if s.read_pause
            && r.row.accepted_blocks.is_multiple_of(64)
            && r.row.accepted_blocks < blocks
        {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}
