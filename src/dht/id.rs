use std::cmp::Ordering;

use super::krpc::NodeId;

pub type Distance = [u8; 20];

pub fn xor_distance(left: NodeId, right: NodeId) -> Distance {
    std::array::from_fn(|index| left[index] ^ right[index])
}

pub fn compare_distance(target: NodeId, left: NodeId, right: NodeId) -> Ordering {
    xor_distance(target, left).cmp(&xor_distance(target, right))
}

pub fn is_closer(target: NodeId, candidate: NodeId, other: NodeId) -> bool {
    compare_distance(target, candidate, other).is_lt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xor_distance_is_zero_for_identical_ids() {
        assert_eq!(xor_distance([0x5a; 20], [0x5a; 20]), [0; 20]);
    }

    #[test]
    fn xor_distance_operates_on_all_160_bits() {
        let mut left = [0; 20];
        left[0] = 0x80;
        left[19] = 0x01;
        let mut right = [0; 20];
        right[0] = 0x40;
        right[19] = 0x03;

        let distance = xor_distance(left, right);
        assert_eq!(distance[0], 0xc0);
        assert_eq!(distance[19], 0x02);
        assert!(distance[1..19].iter().all(|byte| *byte == 0));
    }

    #[test]
    fn smaller_big_endian_xor_value_is_closer() {
        let target = [0; 20];
        let mut closer = [0; 20];
        closer[19] = 1;
        let mut farther = [0; 20];
        farther[0] = 1;

        assert_eq!(compare_distance(target, closer, farther), Ordering::Less);
        assert!(is_closer(target, closer, farther));
        assert!(!is_closer(target, farther, closer));
    }
}
