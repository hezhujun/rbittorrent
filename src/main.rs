
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};

mod bencode;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut file = File::open("ubuntu-24.04-beta-desktop-amd64.iso.torrent").await?;
    let mut buffer_reader = BufReader::new(file);
    let mut buffer = Vec::new();
    buffer_reader.read_to_end(&mut buffer).await?;
    
    Ok(())
}