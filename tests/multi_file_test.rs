use std::path::PathBuf;

use rbittorrent::bencode::BencodeValue;
use rbittorrent::bittorrent_value::BittorrentValue;
use rbittorrent::metainfo::{Metainfo, MetainfoFile};

/// 测试读取 folder_test torrent 文件（多文件模式）
#[tokio::test]
async fn test_read_folder_test_torrent() {
    // 获取测试资源文件路径
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("tests/resources/folder_test.torrent");

    // 读取文件内容
    let buffer = tokio::fs::read(&path)
        .await
        .expect("无法读取 folder_test.torrent");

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

    // 验证文件模式
    match &metainfo.info.file_info {
        MetainfoFile::Directory(dir_info) => {
            println!("文件夹模式（包含 {} 个文件）:", dir_info.files.len());
            for file in &dir_info.files {
                println!("  - {} ({} 字节)", file.path.join("/"), file.length);
            }
            // 验证 path 是 Vec<String> 类型
            assert!(!dir_info.files.is_empty(), "文件列表不应为空");
            for file in &dir_info.files {
                assert!(!file.path.is_empty(), "每个文件的 path 不应为空");
            }
        }
        MetainfoFile::File(file_info) => {
            println!("单文件模式: {} 字节", file_info.length);
        }
    }

    println!("测试通过:");
    println!("  - 文件名/目录名: {}", metainfo.info.name);
    println!("  - Announce URL: {}", metainfo.announce);
    println!("  - Piece 长度: {} 字节", metainfo.info.piece_length);
    println!("  - Piece 数量: {}", metainfo.info.pieces.len());
}

/// 测试多文件 torrent 的往返转换
#[tokio::test]
async fn test_folder_test_roundtrip() {
    // 获取测试资源文件路径
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("tests/resources/folder_test.torrent");

    // 读取原始文件内容
    let original_buffer = tokio::fs::read(&path)
        .await
        .expect("无法读取 folder_test.torrent");

    // 解码
    let bencode_value = BencodeValue::decode(&original_buffer)
        .expect("无法解码 Bencode");

    // 转换为 BittorrentValue
    let bittorrent_value = BittorrentValue::from(bencode_value);

    // 解析为 Metainfo
    let metainfo = Metainfo::try_from(bittorrent_value)
        .expect("无法解析 Metainfo");

    // 保存原始信息用于验证
    let original_announce = metainfo.announce.clone();
    let original_name = metainfo.info.name.clone();
    let original_piece_length = metainfo.info.piece_length;
    let original_pieces_count = metainfo.info.pieces.len();

    // 将 Metainfo 转换回 BittorrentValue
    let bittorrent_value_back: BittorrentValue = metainfo.into();

    // 将 BittorrentValue 转换回 BencodeValue
    let bencode_back: BencodeValue = bittorrent_value_back.into();

    // 验证可以成功重新编码
    let re_encoded = bencode_back.encode();
    assert!(!re_encoded.is_empty(), "重新编码的结果不应为空");

    // 重新解析验证结构正确
    let bencode_value_re = BencodeValue::decode(&re_encoded)
        .expect("重新编码的数据无法解码");
    let bittorrent_value_re = BittorrentValue::from(bencode_value_re);
    let metainfo_re = Metainfo::try_from(bittorrent_value_re)
        .expect("重新解析的 Metainfo 失败");

    // 验证关键信息一致
    assert_eq!(original_announce, metainfo_re.announce);
    assert_eq!(original_name, metainfo_re.info.name);
    assert_eq!(original_piece_length, metainfo_re.info.piece_length);
    assert_eq!(original_pieces_count, metainfo_re.info.pieces.len());

    println!("多文件 torrent 往返转换测试通过:");
    println!("  - 原始文件大小: {} 字节", original_buffer.len());
    println!("  - 重新编码大小: {} 字节", re_encoded.len());
}

/// 测试所有 torrent 文件的解析
#[tokio::test]
async fn test_all_torrent_files_parseable() {
    let torrent_files = [
        "ubuntu-24.04-beta-desktop-amd64.iso.torrent",
        "folder_test.torrent",
    ];

    for torrent_file in &torrent_files {
        let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        path.push("tests/resources");
        path.push(torrent_file);

        println!("\n测试文件: {}", torrent_file);

        // 读取文件内容
        let buffer = tokio::fs::read(&path)
            .await
            .expect(&format!("无法读取 {}", torrent_file));

        // 解码 Bencode
        let bencode_value = BencodeValue::decode(&buffer)
            .expect(&format!("无法解码 {}", torrent_file));

        // 转换为 BittorrentValue
        let bittorrent_value = BittorrentValue::from(bencode_value);

        // 解析为 Metainfo
        let metainfo = Metainfo::try_from(bittorrent_value)
            .expect(&format!("无法解析 {}", torrent_file));

        println!("  ✓ 成功解析");
        println!("    - 文件名: {}", metainfo.info.name);
        println!("    - Piece 数量: {}", metainfo.info.pieces.len());
        println!("    - 文件大小: {} 字节", buffer.len());

        // 验证 path 字段类型
        if let MetainfoFile::Directory(dir_info) = &metainfo.info.file_info {
            for file in &dir_info.files {
                assert!(!file.path.is_empty(), "path Vec 不应为空");
            }
        }
    }

    println!("\n所有 torrent 文件解析测试通过！");
}