use std::path::PathBuf;

use rbittorrent::bencode::BencodeValue;
use rbittorrent::bittorrent_value::BittorrentValue;
use rbittorrent::metainfo::Metainfo;

/// 测试读取 Ubuntu torrent 文件并解析
#[tokio::test]
async fn test_read_ubuntu_torrent_file() {
    // 获取测试资源文件路径
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("tests/resources/ubuntu-24.04-beta-desktop-amd64.iso.torrent");

    // 读取文件内容
    let buffer = tokio::fs::read(&path)
        .await
        .expect("无法读取 torrent 文件");

    // 解码 Bencode
    let bencode_value = BencodeValue::decode(&buffer)
        .expect("无法解码 Bencode");

    // 转换为 BittorrentValue
    let bittorrent_value = BittorrentValue::from(bencode_value);

    // 解析为 Metainfo
    let metainfo = Metainfo::try_from(bittorrent_value)
        .expect("无法解析 Metainfo");

    // 验证基本字段
    assert!(!metainfo.announce.is_empty(), "announce URL 不应为空");
    assert!(!metainfo.info.name.is_empty(), "文件名不应为空");
    assert!(metainfo.info.piece_length > 0, "piece length 应该大于 0");
    assert!(!metainfo.info.pieces.is_empty(), "pieces 不应为空");

    // 验证文件信息
    match &metainfo.info.file_info {
        rbittorrent::metainfo::MetainfoFile::File(file_info) => {
            assert!(file_info.length > 0, "文件大小应该大于 0");
            println!("单文件模式: {} 字节", file_info.length);
        }
        rbittorrent::metainfo::MetainfoFile::Directory(dir_info) => {
            assert!(!dir_info.files.is_empty(), "目录中的文件列表不应为空");
            println!("目录模式: {} 个文件", dir_info.files.len());
        }
    }

    // 打印解析结果
    println!("Torrent 文件解析成功:");
    println!("  - 文件名: {}", metainfo.info.name);
    println!("  - Announce URL: {}", metainfo.announce);
    println!("  - Piece 长度: {} 字节", metainfo.info.piece_length);
    println!("  - Piece 数量: {}", metainfo.info.pieces.len());
}

/// 测试 torrent 文件的 bencode 编码解码往返
#[tokio::test]
async fn test_torrent_bencode_roundtrip() {
    // 获取测试资源文件路径
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("tests/resources/ubuntu-24.04-beta-desktop-amd64.iso.torrent");

    // 读取原始文件内容
    let original_buffer = tokio::fs::read(&path)
        .await
        .expect("无法读取 torrent 文件");

    // 解码
    let bencode_value = BencodeValue::decode(&original_buffer)
        .expect("无法解码 Bencode");

    // 重新编码
    let re_encoded = bencode_value.encode();

    // 验证往返编码后内容相同
    assert_eq!(
        original_buffer.len(),
        re_encoded.len(),
        "重新编码后的长度应该相同"
    );
    assert_eq!(
        original_buffer,
        re_encoded,
        "重新编码后的内容应该与原始内容相同"
    );
}

/// 测试 torrent 文件的完整解析流程
#[tokio::test]
async fn test_torrent_complete_parsing_flow() {
    // 获取测试资源文件路径
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("tests/resources/ubuntu-24.04-beta-desktop-amd64.iso.torrent");

    // 读取文件
    let buffer = tokio::fs::read(&path)
        .await
        .expect("无法读取 torrent 文件");

    // 第一阶段: Bencode 解码
    let bencode_value = BencodeValue::decode(&buffer)
        .expect("Bencode 解码失败");

    // 第二阶段: 转换为 BittorrentValue
    let bittorrent_value = BittorrentValue::from(bencode_value);

    // 第三阶段: 解析为 Metainfo
    let metainfo = Metainfo::try_from(bittorrent_value)
        .expect("Metainfo 解析失败");

    // 第四阶段: 将 Metainfo 转换回 BittorrentValue
    let bittorrent_value_back: BittorrentValue = metainfo.into();

    // 第五阶段: 将 BittorrentValue 转换回 BencodeValue
    let bencode_back: BencodeValue = bittorrent_value_back.into();

    // 验证可以成功重新编码
    let re_encoded = bencode_back.encode();
    assert!(!re_encoded.is_empty(), "重新编码的结果不应为空");

    // 打印解析过程中的关键信息
    // 需要重新解析一次来打印信息
    let buffer2 = tokio::fs::read(&path).await.expect("无法读取 torrent 文件");
    let bencode_value2 = BencodeValue::decode(&buffer2).expect("Bencode 解码失败");
    let bittorrent_value2 = BittorrentValue::from(bencode_value2);
    let metainfo2 = Metainfo::try_from(bittorrent_value2).expect("Metainfo 解析失败");

    println!("完整解析流程测试通过:");
    println!("  - 原始 Bencode 字节数: {}", buffer.len());
    println!("  - Metainfo 文件名: {}", metainfo2.info.name);
    println!("  - 重新编码字节数: {}", re_encoded.len());
}