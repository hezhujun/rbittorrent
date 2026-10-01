use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
pub struct PipelineCapture(Arc<Mutex<Vec<u8>>>);

pub struct CaptureWriter(Arc<Mutex<Vec<u8>>>);
impl Write for CaptureWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for PipelineCapture {
    type Writer = CaptureWriter;
    fn make_writer(&'a self) -> Self::Writer {
        CaptureWriter(Arc::clone(&self.0))
    }
}

impl PipelineCapture {
    pub fn install() -> Self {
        let capture = Self::default();
        tracing_subscriber::fmt()
            .with_env_filter("off,rbittorrent::pipeline_timing=debug")
            .without_time()
            .with_ansi(false)
            .with_writer(capture.clone())
            .try_init()
            .expect("pipeline fixture owns its integration-test process subscriber");
        capture
    }

    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    pub fn retain(&self) {
        let text = self.text();
        if let Some(path) = std::env::var_os("RBITTORRENT_PIPELINE_TEST_LOG") {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .expect("pipeline evidence path must be new and writable");
            file.write_all(text.as_bytes()).unwrap();
        } else {
            println!("{text}");
        }
    }
}

/// Parse only the dedicated schema; all values here are identifiers or integers.
/// Other logging targets cannot accidentally satisfy the stage assertions.
fn records(text: &str, hash: &str) -> Vec<BTreeMap<String, String>> {
    text.lines()
        .filter(|line| line.contains("rbittorrent::pipeline_timing:"))
        .map(|line| {
            line.split_whitespace()
                .filter_map(|part| part.split_once('='))
                .map(|(key, value)| (key.to_owned(), value.trim_matches('"').to_owned()))
                .collect::<BTreeMap<_, _>>()
        })
        .filter(|fields| fields.get("info_hash").is_some_and(|value| value == hash))
        .collect()
}

pub fn assert_download_pipeline(text: &str, hash: &str) {
    let records = records(text, hash);
    assert!(
        !records.is_empty(),
        "pipeline capture must not silently be empty"
    );
    let mut stages = HashMap::new();
    let mut finished = HashSet::new();
    let mut milestones = HashMap::new();
    let mut pending_checkpoint_acks = Vec::new();
    let mut ack_count = 0;
    for (position, record) in records.iter().enumerate() {
        assert_eq!(record.get("pipeline_schema").map(String::as_str), Some("1"));
        let stage = record.get("stage").expect("stage name");
        let at = record.get("at_us").unwrap().parse::<u64>().unwrap();
        match record.get("phase").map(String::as_str) {
            Some("start") => {
                let id = record.get("stage_id").unwrap().parse::<u64>().unwrap();
                assert!(
                    stages.insert(id, (stage.clone(), at, position)).is_none(),
                    "duplicate stage start {id}"
                );
            }
            Some("end") => {
                let id = record.get("stage_id").unwrap().parse::<u64>().unwrap();
                let (name, start, started_position) =
                    stages.get(&id).expect("end must have a start");
                assert_eq!(name, stage);
                assert!(at >= *start && position > *started_position);
                assert!(finished.insert(id), "stage must end exactly once");
                let outcome = record.get("outcome").unwrap().as_str();
                assert!(matches!(outcome, "success" | "error" | "abandoned"));
                record.get("elapsed_us").unwrap().parse::<u64>().unwrap();
                if stage == "checkpoint" && outcome == "success" {
                    pending_checkpoint_acks.push((position, at));
                }
            }
            Some("event") => {
                record.get("units").unwrap().parse::<u64>().unwrap();
                milestones.entry(stage.as_str()).or_insert((position, at));
                if stage == "checkpoint_ack" {
                    let (persisted_position, persisted_at) = pending_checkpoint_acks
                        .pop()
                        .expect("ACK requires a distinct successful persistence stage");
                    assert!(persisted_position < position && persisted_at <= at);
                    ack_count += 1;
                }
            }
            phase => panic!("unknown pipeline phase: {phase:?}"),
        }
    }
    assert_eq!(
        stages.len(),
        finished.len(),
        "no stage may disappear on shutdown"
    );
    for name in ["tracker_http", "connect", "handshake", "checkpoint"] {
        assert!(
            stages.values().any(|(stage, _, _)| stage == name),
            "missing real {name} stage"
        );
    }
    let sequence = [
        "candidates_ready",
        "candidates_delivered",
        "first_payload_block",
        "first_verified_piece",
        "checkpoint_ack",
    ];
    let mut previous = None;
    for name in sequence {
        let current = *milestones
            .get(name)
            .unwrap_or_else(|| panic!("missing {name} milestone"));
        if let Some((position, at)) = previous {
            assert!(
                current.0 > position && current.1 >= at,
                "{name} is out of causal order"
            );
        }
        previous = Some(current);
    }
    assert_eq!(
        ack_count, 1,
        "the one-piece fixture has exactly one reliable piece ACK"
    );
    assert!(pending_checkpoint_acks.is_empty());
}
