//! Controlled request-window experiment, not a production PeerSession benchmark.
#[path = "request_window_baseline/model.rs"]
mod model;
#[path = "../src/peer/request_window.rs"]
mod request_window;
#[path = "request_window_baseline/seed.rs"]
mod seed;

use model::{Policy, Scenario};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut mode = "model".to_string();
    let mut case = "low".to_string();
    let mut policy = Policy::Baseline;
    let mut blocks = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let value = args.next().ok_or("each argument requires a value")?;
        match arg.as_str() {
            "--mode" => mode = value,
            "--case" => case = value,
            "--policy" => policy = Policy::parse(&value)?,
            "--blocks" => blocks = Some(value.parse::<usize>()?),
            _ => return Err(format!("unknown argument {arg}").into()),
        }
    }
    let scenario = Scenario::named(&case)?;
    let blocks = blocks.unwrap_or(2048);
    if blocks == 0 || blocks > 8192 {
        return Err("blocks must be 1..8192".into());
    }
    let result = match mode.as_str() {
        "model" => model::run(scenario, policy, blocks),
        "tcp" => seed::run(scenario, policy, blocks)
            .await
            .map_err(std::io::Error::other)?,
        _ => return Err("mode must be model or tcp".into()),
    };
    println!("{}", serde_json::to_string(&result)?);
    Ok(())
}
