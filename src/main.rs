
use rbittorrent::bencode::BencodeValue;
use rbittorrent::bittorrent_value::BittorrentValue;
use rbittorrent::metainfo::Metainfo;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 从测试资源目录读取 torrent 文件
    let torrent_path = "tests/resources/folder_test.torrent";
    let filepath = "/home/user/Downloads/言鸟普通话测试APP赠送资料.zip";
    let metainfo = Metainfo::create_metainfo("https://torrent.ubuntu.com/announce".to_string(), filepath, 1 << 20).await?;
    println!("{:?}", &metainfo);
    let json_str = serde_json::to_string_pretty(&metainfo)?;
    tokio::fs::write("metainfo.json", json_str).await?;

    Ok(())
}