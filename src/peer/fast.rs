use std::collections::BTreeSet;
use std::error::Error;
use std::net::Ipv4Addr;

use sha1::{Digest, Sha1};

pub fn generate_allowed_fast_set(
    info_hash: [u8; 20],
    peer_ip: Ipv4Addr,
    piece_count: usize,
    requested_count: usize,
) -> Result<Vec<u32>, Box<dyn Error>> {
    if piece_count == 0 || requested_count == 0 {
        return Ok(Vec::new());
    }
    let piece_count_u32 = u32::try_from(piece_count)?;
    let target_count = requested_count.min(piece_count);
    let octets = peer_ip.octets();
    let mut input = Vec::with_capacity(24);
    input.extend_from_slice(&[octets[0], octets[1], octets[2], 0]);
    input.extend_from_slice(&info_hash);
    let mut selected = BTreeSet::new();
    let mut ordered = Vec::with_capacity(target_count);

    while ordered.len() < target_count {
        let digest: [u8; 20] = Sha1::digest(&input).into();
        for bytes in digest.chunks_exact(4) {
            let index = u32::from_be_bytes(bytes.try_into()?) % piece_count_u32;
            if selected.insert(index) {
                ordered.push(index);
                if ordered.len() == target_count {
                    break;
                }
            }
        }
        input.clear();
        input.extend_from_slice(&digest);
    }
    Ok(ordered)
}

#[cfg(test)]
mod tests {
    use super::generate_allowed_fast_set;

    #[test]
    fn allowed_fast_set_matches_bep6_vectors_and_is_prefix_stable() {
        let info_hash = [0xaa; 20];
        let ip = "80.4.4.200".parse().unwrap();

        assert_eq!(
            generate_allowed_fast_set(info_hash, ip, 1313, 7).unwrap(),
            vec![1059, 431, 808, 1217, 287, 376, 1188]
        );
        assert_eq!(
            generate_allowed_fast_set(info_hash, ip, 1313, 9).unwrap(),
            vec![1059, 431, 808, 1217, 287, 376, 1188, 353, 508]
        );
    }

    #[test]
    fn allowed_fast_set_caps_at_piece_count_and_handles_empty_inputs() {
        assert_eq!(
            generate_allowed_fast_set([1; 20], "127.0.0.1".parse().unwrap(), 2, 10)
                .unwrap()
                .len(),
            2
        );
        assert!(
            generate_allowed_fast_set([1; 20], "127.0.0.1".parse().unwrap(), 0, 10)
                .unwrap()
                .is_empty()
        );
    }
}
