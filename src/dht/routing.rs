use std::net::SocketAddrV4;

use super::id::compare_distance;
use super::krpc::NodeId;

pub const GOOD_NODE_WINDOW_SECONDS: u64 = 15 * 60;
pub const BUCKET_REFRESH_INTERVAL_SECONDS: u64 = 15 * 60;
pub const BAD_NODE_FAILURE_COUNT: u8 = 2;
pub const BUCKET_SIZE: usize = 8;
const NODE_ID_BITS: u8 = 160;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum NodeHealth {
    Good,
    Questionable,
    Bad,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DhtNode {
    pub id: NodeId,
    pub address: SocketAddrV4,
    pub last_responded_at: Option<u64>,
    pub last_queried_us_at: Option<u64>,
    pub failed_queries: u8,
}

impl DhtNode {
    pub fn new(id: NodeId, address: SocketAddrV4) -> Self {
        Self {
            id,
            address,
            last_responded_at: None,
            last_queried_us_at: None,
            failed_queries: 0,
        }
    }

    pub fn health_at(&self, now_seconds: u64) -> NodeHealth {
        if self.failed_queries >= BAD_NODE_FAILURE_COUNT {
            return NodeHealth::Bad;
        }
        let recently_responded = self
            .last_responded_at
            .is_some_and(|at| now_seconds.saturating_sub(at) <= GOOD_NODE_WINDOW_SECONDS);
        let recently_queried_us = self
            .last_queried_us_at
            .is_some_and(|at| now_seconds.saturating_sub(at) <= GOOD_NODE_WINDOW_SECONDS);
        if recently_responded || (self.last_responded_at.is_some() && recently_queried_us) {
            NodeHealth::Good
        } else {
            NodeHealth::Questionable
        }
    }

    pub fn record_response(&mut self, now_seconds: u64) {
        self.last_responded_at = Some(now_seconds);
        self.failed_queries = 0;
    }

    pub fn record_query_from_node(&mut self, now_seconds: u64) {
        self.last_queried_us_at = Some(now_seconds);
    }

    pub fn record_query_failure(&mut self) {
        self.failed_queries = self.failed_queries.saturating_add(1);
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum BucketInsertResult {
    Added,
    Updated,
    ReplacedBad { id: NodeId },
    DiscardedFull,
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct Bucket {
    nodes: Vec<DhtNode>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct BucketRange {
    prefix: NodeId,
    prefix_len: u8,
}

impl BucketRange {
    pub fn root() -> Self {
        Self {
            prefix: [0; 20],
            prefix_len: 0,
        }
    }

    pub fn prefix_len(&self) -> u8 {
        self.prefix_len
    }

    pub fn contains(&self, id: NodeId) -> bool {
        (0..self.prefix_len).all(|bit| bit_at(self.prefix, bit) == bit_at(id, bit))
    }

    pub fn refresh_target_from_entropy(&self, mut entropy: NodeId) -> NodeId {
        for bit in 0..self.prefix_len {
            set_bit_to(&mut entropy, bit, bit_at(self.prefix, bit));
        }
        entropy
    }

    pub fn split(&self) -> Option<(Self, Self)> {
        if self.prefix_len == NODE_ID_BITS {
            return None;
        }
        let next_prefix_len = self.prefix_len + 1;
        let left = Self {
            prefix: self.prefix,
            prefix_len: next_prefix_len,
        };
        let mut right_prefix = self.prefix;
        set_bit(&mut right_prefix, self.prefix_len);
        let right = Self {
            prefix: right_prefix,
            prefix_len: next_prefix_len,
        };
        Some((left, right))
    }
}

fn bit_at(id: NodeId, bit: u8) -> bool {
    let byte = usize::from(bit / 8);
    let shift = 7 - (bit % 8);
    id[byte] & (1 << shift) != 0
}

fn set_bit(id: &mut NodeId, bit: u8) {
    let byte = usize::from(bit / 8);
    let shift = 7 - (bit % 8);
    id[byte] |= 1 << shift;
}

fn set_bit_to(id: &mut NodeId, bit: u8, value: bool) {
    let byte = usize::from(bit / 8);
    let shift = 7 - (bit % 8);
    if value {
        id[byte] |= 1 << shift;
    } else {
        id[byte] &= !(1 << shift);
    }
}

impl Bucket {
    pub fn nodes(&self) -> &[DhtNode] {
        &self.nodes
    }

    pub fn insert(&mut self, node: DhtNode, now_seconds: u64) -> BucketInsertResult {
        if let Some(existing) = self
            .nodes
            .iter_mut()
            .find(|existing| existing.id == node.id)
        {
            *existing = node;
            return BucketInsertResult::Updated;
        }
        if self.nodes.len() < BUCKET_SIZE {
            self.nodes.push(node);
            return BucketInsertResult::Added;
        }
        if let Some(index) = self
            .nodes
            .iter()
            .position(|existing| existing.health_at(now_seconds) == NodeHealth::Bad)
        {
            let id = self.nodes[index].id;
            self.nodes[index] = node;
            return BucketInsertResult::ReplacedBad { id };
        }
        BucketInsertResult::DiscardedFull
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RoutingBucket {
    range: BucketRange,
    bucket: Bucket,
    last_changed_at: Option<u64>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct BucketRefreshPlan {
    pub range: BucketRange,
    pub target: NodeId,
}

impl RoutingBucket {
    pub fn range(&self) -> BucketRange {
        self.range
    }

    pub fn nodes(&self) -> &[DhtNode] {
        self.bucket.nodes()
    }

    pub fn last_changed_at(&self) -> Option<u64> {
        self.last_changed_at
    }

    pub fn refresh_target_from_entropy(&self, entropy: NodeId) -> NodeId {
        self.range.refresh_target_from_entropy(entropy)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum RoutingTableInsertResult {
    Added,
    Updated,
    ReplacedBad { id: NodeId },
    DiscardedFull,
    IgnoredLocalNode,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RoutingTable {
    local_id: NodeId,
    buckets: Vec<RoutingBucket>,
}

impl RoutingTable {
    pub fn new(local_id: NodeId) -> Self {
        Self {
            local_id,
            buckets: vec![RoutingBucket {
                range: BucketRange::root(),
                bucket: Bucket::default(),
                last_changed_at: None,
            }],
        }
    }

    pub fn buckets(&self) -> &[RoutingBucket] {
        &self.buckets
    }

    pub fn stale_buckets(&self, now_seconds: u64) -> Vec<&RoutingBucket> {
        self.buckets
            .iter()
            .filter(|bucket| {
                bucket.last_changed_at.is_some_and(|changed_at| {
                    now_seconds.saturating_sub(changed_at) >= BUCKET_REFRESH_INTERVAL_SECONDS
                })
            })
            .collect()
    }

    pub fn plan_stale_bucket_refreshes(
        &self,
        now_seconds: u64,
        mut next_entropy: impl FnMut() -> NodeId,
    ) -> Vec<BucketRefreshPlan> {
        self.stale_buckets(now_seconds)
            .into_iter()
            .map(|bucket| BucketRefreshPlan {
                range: bucket.range,
                target: bucket.refresh_target_from_entropy(next_entropy()),
            })
            .collect()
    }

    pub fn record_bucket_refresh(
        &mut self,
        range: BucketRange,
        successful_responses: usize,
        now_seconds: u64,
    ) -> bool {
        if successful_responses == 0 {
            return false;
        }
        let Some(bucket) = self.buckets.iter_mut().find(|bucket| bucket.range == range) else {
            return false;
        };
        bucket.last_changed_at = Some(now_seconds);
        true
    }

    pub fn closest_good_nodes(&self, target: NodeId, now_seconds: u64) -> Vec<&DhtNode> {
        let mut nodes: Vec<_> = self
            .buckets
            .iter()
            .flat_map(RoutingBucket::nodes)
            .filter(|node| node.health_at(now_seconds) == NodeHealth::Good)
            .collect();
        nodes.sort_by(|left, right| compare_distance(target, left.id, right.id));
        nodes.truncate(BUCKET_SIZE);
        nodes
    }

    pub fn good_nodes(&self, now_seconds: u64) -> Vec<&DhtNode> {
        let mut nodes: Vec<_> = self
            .buckets
            .iter()
            .flat_map(RoutingBucket::nodes)
            .filter(|node| node.health_at(now_seconds) == NodeHealth::Good)
            .collect();
        nodes.sort_by_key(|node| (node.id, node.address));
        nodes
    }

    pub fn questionable_nodes(&self, now_seconds: u64) -> Vec<DhtNode> {
        self.buckets
            .iter()
            .flat_map(RoutingBucket::nodes)
            .filter(|node| node.health_at(now_seconds) == NodeHealth::Questionable)
            .cloned()
            .collect()
    }

    pub fn record_response(&mut self, id: NodeId, now_seconds: u64) -> bool {
        let Some(node) = self
            .buckets
            .iter_mut()
            .flat_map(|bucket| bucket.bucket.nodes.iter_mut())
            .find(|node| node.id == id)
        else {
            return false;
        };
        node.record_response(now_seconds);
        true
    }

    pub fn record_response_from(
        &mut self,
        id: NodeId,
        address: SocketAddrV4,
        now_seconds: u64,
    ) -> RoutingTableInsertResult {
        if let Some(node) = self
            .buckets
            .iter_mut()
            .flat_map(|bucket| bucket.bucket.nodes.iter_mut())
            .find(|node| node.id == id)
        {
            node.address = address;
            node.record_response(now_seconds);
            return RoutingTableInsertResult::Updated;
        }
        let mut node = DhtNode::new(id, address);
        node.record_response(now_seconds);
        self.insert(node, now_seconds)
    }

    pub fn record_query_failure(&mut self, id: NodeId) -> bool {
        let Some(node) = self
            .buckets
            .iter_mut()
            .flat_map(|bucket| bucket.bucket.nodes.iter_mut())
            .find(|node| node.id == id)
        else {
            return false;
        };
        node.record_query_failure();
        true
    }

    pub fn insert(&mut self, node: DhtNode, now_seconds: u64) -> RoutingTableInsertResult {
        if node.id == self.local_id {
            return RoutingTableInsertResult::IgnoredLocalNode;
        }
        loop {
            let index = self
                .buckets
                .iter()
                .position(|entry| entry.range.contains(node.id))
                .expect("routing table ranges must cover the complete node ID space");
            let result = self.buckets[index].bucket.insert(node.clone(), now_seconds);
            match result {
                BucketInsertResult::Added => {
                    self.buckets[index].last_changed_at = Some(now_seconds);
                    return RoutingTableInsertResult::Added;
                }
                BucketInsertResult::Updated => return RoutingTableInsertResult::Updated,
                BucketInsertResult::ReplacedBad { id } => {
                    self.buckets[index].last_changed_at = Some(now_seconds);
                    return RoutingTableInsertResult::ReplacedBad { id };
                }
                BucketInsertResult::DiscardedFull => {}
            }

            let range = self.buckets[index].range;
            if !range.contains(self.local_id) {
                return RoutingTableInsertResult::DiscardedFull;
            }
            let Some((left_range, right_range)) = range.split() else {
                return RoutingTableInsertResult::DiscardedFull;
            };
            let existing_nodes = std::mem::take(&mut self.buckets[index].bucket.nodes);
            let mut left = RoutingBucket {
                range: left_range,
                bucket: Bucket::default(),
                last_changed_at: Some(now_seconds),
            };
            let mut right = RoutingBucket {
                range: right_range,
                bucket: Bucket::default(),
                last_changed_at: Some(now_seconds),
            };
            for existing in existing_nodes {
                let destination = if left.range.contains(existing.id) {
                    &mut left.bucket
                } else {
                    &mut right.bucket
                };
                destination.nodes.push(existing);
            }
            self.buckets.splice(index..=index, [left, right]);
        }
    }

    pub fn record_query(
        &mut self,
        id: NodeId,
        address: SocketAddrV4,
        now_seconds: u64,
    ) -> RoutingTableInsertResult {
        if let Some(node) = self
            .buckets
            .iter_mut()
            .flat_map(|bucket| bucket.bucket.nodes.iter_mut())
            .find(|node| node.id == id)
        {
            node.address = address;
            node.record_query_from_node(now_seconds);
            return RoutingTableInsertResult::Updated;
        }
        let mut node = DhtNode::new(id, address);
        node.record_query_from_node(now_seconds);
        self.insert(node, now_seconds)
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddrV4};

    use super::*;

    fn node() -> DhtNode {
        DhtNode::new(
            [1; 20],
            SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 6881),
        )
    }

    fn numbered_node(number: u8) -> DhtNode {
        DhtNode::new(
            [number; 20],
            SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, number), 6000 + number as u16),
        )
    }

    fn node_with_first_byte(first_byte: u8, number: u8) -> DhtNode {
        let mut id = [number; 20];
        id[0] = first_byte;
        DhtNode::new(
            id,
            SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, number), 7000 + number as u16),
        )
    }

    fn good_node_with_distance(distance: u8) -> DhtNode {
        let mut id = [0; 20];
        id[19] = distance;
        let mut node = DhtNode::new(
            id,
            SocketAddrV4::new(
                Ipv4Addr::new(198, 51, 100, distance),
                8000 + distance as u16,
            ),
        );
        node.record_response(100);
        node
    }

    #[test]
    fn node_that_responded_within_fifteen_minutes_is_good() {
        let mut node = node();
        node.record_response(100);

        assert_eq!(
            node.health_at(100 + GOOD_NODE_WINDOW_SECONDS),
            NodeHealth::Good
        );
        assert_eq!(
            node.health_at(101 + GOOD_NODE_WINDOW_SECONDS),
            NodeHealth::Questionable
        );
    }

    #[test]
    fn previously_responsive_node_must_have_recent_inbound_query_to_remain_good() {
        let mut node = node();
        node.record_response(0);
        node.record_query_from_node(100);

        assert_eq!(
            node.health_at(100 + GOOD_NODE_WINDOW_SECONDS),
            NodeHealth::Good
        );
        assert_eq!(
            node.health_at(101 + GOOD_NODE_WINDOW_SECONDS),
            NodeHealth::Questionable
        );
    }

    #[test]
    fn two_failures_make_node_bad_until_a_response_recovers_it() {
        let mut node = node();
        node.record_query_failure();
        assert_eq!(node.health_at(0), NodeHealth::Questionable);
        node.record_query_failure();
        assert_eq!(node.health_at(0), NodeHealth::Bad);

        node.record_response(1);
        assert_eq!(node.health_at(1), NodeHealth::Good);
    }

    #[test]
    fn bucket_holds_k_nodes_and_updates_existing_node_id() {
        let mut bucket = Bucket::default();
        for number in 1..=BUCKET_SIZE as u8 {
            assert_eq!(
                bucket.insert(numbered_node(number), 0),
                BucketInsertResult::Added
            );
        }
        let mut replacement = numbered_node(1);
        replacement.address.set_port(7001);

        assert_eq!(
            bucket.insert(replacement.clone(), 0),
            BucketInsertResult::Updated
        );
        assert_eq!(bucket.nodes().len(), BUCKET_SIZE);
        assert_eq!(bucket.nodes()[0], replacement);
    }

    #[test]
    fn full_bucket_replaces_bad_node_but_keeps_live_nodes() {
        let mut bucket = Bucket::default();
        for number in 1..=BUCKET_SIZE as u8 {
            bucket.insert(numbered_node(number), 0);
        }
        bucket.nodes[3].record_query_failure();
        bucket.nodes[3].record_query_failure();

        assert_eq!(
            bucket.insert(numbered_node(9), 0),
            BucketInsertResult::ReplacedBad { id: [4; 20] }
        );
        assert!(bucket.nodes().iter().any(|node| node.id == [9; 20]));
        assert!(!bucket.nodes().iter().any(|node| node.id == [4; 20]));
    }

    #[test]
    fn full_bucket_without_bad_node_discards_candidate() {
        let mut bucket = Bucket::default();
        for number in 1..=BUCKET_SIZE as u8 {
            bucket.insert(numbered_node(number), 0);
        }

        assert_eq!(
            bucket.insert(numbered_node(9), 0),
            BucketInsertResult::DiscardedFull
        );
        assert!(bucket.nodes().iter().all(|node| node.id != [9; 20]));
    }

    #[test]
    fn root_bucket_contains_every_160_bit_node_id() {
        let root = BucketRange::root();
        assert!(root.contains([0; 20]));
        assert!(root.contains([0xff; 20]));
    }

    #[test]
    fn splitting_bucket_divides_id_space_by_next_most_significant_bit() {
        let (left, right) = BucketRange::root().split().unwrap();
        let mut lower_half = [0; 20];
        lower_half[19] = 1;
        let mut upper_half = [0; 20];
        upper_half[0] = 0x80;

        assert_eq!(left.prefix_len(), 1);
        assert_eq!(right.prefix_len(), 1);
        assert!(left.contains(lower_half));
        assert!(!right.contains(lower_half));
        assert!(!left.contains(upper_half));
        assert!(right.contains(upper_half));
    }

    #[test]
    fn successive_split_uses_following_bit_without_changing_prior_prefix() {
        let (left, _) = BucketRange::root().split().unwrap();
        let (zero_zero, zero_one) = left.split().unwrap();
        let mut id = [0; 20];
        id[0] = 0b0100_0000;

        assert!(!zero_zero.contains(id));
        assert!(zero_one.contains(id));
    }

    #[test]
    fn bucket_refresh_target_keeps_range_prefix_and_entropy_suffix() {
        let entropy = [0xff; 20];
        let root = BucketRange::root();
        assert_eq!(root.refresh_target_from_entropy(entropy), entropy);

        let (left, right) = root.split().unwrap();
        let left_target = left.refresh_target_from_entropy(entropy);
        assert!(left.contains(left_target));
        assert_eq!(left_target[0], 0x7f);
        assert_eq!(&left_target[1..], &[0xff; 19]);

        let zero_entropy = [0; 20];
        let right_target = right.refresh_target_from_entropy(zero_entropy);
        assert!(right.contains(right_target));
        assert_eq!(right_target[0], 0x80);
        assert_eq!(&right_target[1..], &[0; 19]);

        let (_, zero_one) = left.split().unwrap();
        let nested_target = zero_one.refresh_target_from_entropy([0xaa; 20]);
        assert!(zero_one.contains(nested_target));
        assert_eq!(nested_target[0] & 0b1100_0000, 0b0100_0000);
        assert_eq!(nested_target[0] & 0b0011_1111, 0xaa & 0b0011_1111);
    }

    #[test]
    fn full_local_bucket_splits_and_redistributes_existing_nodes() {
        let mut table = RoutingTable::new([0; 20]);
        for number in 1..=4 {
            assert_eq!(
                table.insert(node_with_first_byte(0x00, number), 0),
                RoutingTableInsertResult::Added
            );
            assert_eq!(
                table.insert(node_with_first_byte(0x80, number + 4), 0),
                RoutingTableInsertResult::Added
            );
        }

        assert_eq!(
            table.insert(node_with_first_byte(0x01, 9), 0),
            RoutingTableInsertResult::Added
        );
        assert_eq!(table.buckets().len(), 2);
        assert_eq!(table.buckets()[0].nodes().len(), 5);
        assert_eq!(table.buckets()[1].nodes().len(), 4);
        assert!(table.buckets()[0].range().contains([0; 20]));
    }

    #[test]
    fn full_bucket_away_from_local_id_is_not_split() {
        let mut table = RoutingTable::new([0; 20]);
        for number in 1..=BUCKET_SIZE as u8 {
            table.insert(node_with_first_byte(0x80, number), 0);
        }

        assert_eq!(
            table.insert(node_with_first_byte(0x81, 9), 0),
            RoutingTableInsertResult::DiscardedFull
        );
        assert_eq!(table.buckets().len(), 2);
        assert_eq!(table.buckets()[1].nodes().len(), BUCKET_SIZE);
    }

    #[test]
    fn routing_table_does_not_store_its_own_node_id() {
        let local_id = [7; 20];
        let mut table = RoutingTable::new(local_id);

        assert_eq!(
            table.insert(numbered_node(7), 0),
            RoutingTableInsertResult::IgnoredLocalNode
        );
        assert!(table.buckets()[0].nodes().is_empty());
    }

    #[test]
    fn recording_query_updates_address_without_losing_response_history() {
        let mut table = RoutingTable::new([0; 20]);
        let mut node = numbered_node(1);
        node.record_response(100);
        table.insert(node.clone(), 100);
        let new_address = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 99), 6999);

        assert_eq!(
            table.record_query(node.id, new_address, 110),
            RoutingTableInsertResult::Updated
        );

        let stored = &table.buckets()[0].nodes()[0];
        assert_eq!(stored.address, new_address);
        assert_eq!(stored.health_at(110), NodeHealth::Good);
        assert_eq!(stored.last_responded_at, Some(100));
        assert_eq!(stored.last_queried_us_at, Some(110));
    }

    #[test]
    fn recording_response_from_new_address_inserts_good_node() {
        let mut table = RoutingTable::new([0; 20]);
        let address = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 9), 6881);

        assert_eq!(
            table.record_response_from([9; 20], address, 100),
            RoutingTableInsertResult::Added
        );

        let stored = &table.buckets()[0].nodes()[0];
        assert_eq!(stored.address, address);
        assert_eq!(stored.health_at(100), NodeHealth::Good);
    }

    #[test]
    fn routing_bucket_last_changed_tracks_only_node_set_changes() {
        let mut table = RoutingTable::new([0; 20]);
        assert_eq!(table.buckets()[0].last_changed_at(), None);
        let first = numbered_node(1);

        assert_eq!(
            table.insert(first.clone(), 10),
            RoutingTableInsertResult::Added
        );
        assert_eq!(table.buckets()[0].last_changed_at(), Some(10));

        let mut updated = first;
        updated.address.set_port(7001);
        assert_eq!(table.insert(updated, 20), RoutingTableInsertResult::Updated);
        assert_eq!(table.buckets()[0].last_changed_at(), Some(10));
        assert!(table.record_response([1; 20], 30));
        assert_eq!(table.buckets()[0].last_changed_at(), Some(10));

        assert_eq!(
            table.insert(numbered_node(2), 40),
            RoutingTableInsertResult::Added
        );
        assert_eq!(table.buckets()[0].last_changed_at(), Some(40));

        for number in 3..=BUCKET_SIZE as u8 {
            table.insert(numbered_node(number), 45);
        }
        assert_eq!(
            table.insert(node_with_first_byte(0x80, 9), 50),
            RoutingTableInsertResult::Added
        );
        assert_eq!(table.buckets().len(), 2);
        assert!(
            table
                .buckets()
                .iter()
                .all(|bucket| bucket.last_changed_at() == Some(50))
        );
    }

    #[test]
    fn stale_bucket_selection_uses_fifteen_minute_change_boundary() {
        let mut table = RoutingTable::new([0; 20]);
        assert!(table.stale_buckets(u64::MAX).is_empty());
        table.insert(numbered_node(1), 100);

        assert!(
            table
                .stale_buckets(100 + BUCKET_REFRESH_INTERVAL_SECONDS - 1)
                .is_empty()
        );
        assert_eq!(
            table
                .stale_buckets(100 + BUCKET_REFRESH_INTERVAL_SECONDS)
                .len(),
            1
        );

        assert!(table.record_response([1; 20], 900));
        assert_eq!(
            table
                .stale_buckets(100 + BUCKET_REFRESH_INTERVAL_SECONDS)
                .len(),
            1
        );
        table.insert(numbered_node(2), 1_001);
        assert!(
            table
                .stale_buckets(1_001 + BUCKET_REFRESH_INTERVAL_SECONDS - 1)
                .is_empty()
        );
        assert_eq!(
            table
                .stale_buckets(1_001 + BUCKET_REFRESH_INTERVAL_SECONDS)
                .len(),
            1
        );
        assert!(table.stale_buckets(1_000).is_empty());
    }

    #[test]
    fn stale_bucket_refresh_plans_pair_each_range_with_one_target() {
        let mut table = RoutingTable::new([0; 20]);
        for number in 1..=4 {
            table.insert(node_with_first_byte(0x00, number), 100);
            table.insert(node_with_first_byte(0x80, number + 4), 100);
        }
        table.insert(node_with_first_byte(0x01, 9), 100);
        assert_eq!(table.buckets().len(), 2);
        let before = table
            .buckets()
            .iter()
            .map(RoutingBucket::last_changed_at)
            .collect::<Vec<_>>();
        let mut entropy_calls = 0_u8;

        let plans =
            table.plan_stale_bucket_refreshes(100 + BUCKET_REFRESH_INTERVAL_SECONDS, || {
                entropy_calls += 1;
                [entropy_calls; 20]
            });

        assert_eq!(plans.len(), 2);
        assert_eq!(entropy_calls, 2);
        for (plan, bucket) in plans.iter().zip(table.buckets()) {
            assert_eq!(plan.range, bucket.range());
            assert!(plan.range.contains(plan.target));
        }
        assert_eq!(
            table
                .buckets()
                .iter()
                .map(RoutingBucket::last_changed_at)
                .collect::<Vec<_>>(),
            before
        );

        entropy_calls = 0;
        assert!(
            table
                .plan_stale_bucket_refreshes(999, || {
                    entropy_calls += 1;
                    [0; 20]
                })
                .is_empty()
        );
        assert_eq!(entropy_calls, 0);
    }

    #[test]
    fn bucket_refresh_time_changes_only_after_a_successful_response_for_the_same_range() {
        let mut table = RoutingTable::new([0; 20]);
        for number in 1..=4 {
            table.insert(node_with_first_byte(0x00, number), 100);
            table.insert(node_with_first_byte(0x80, number + 4), 100);
        }
        table.insert(node_with_first_byte(0x01, 9), 100);
        let ranges = table
            .buckets()
            .iter()
            .map(RoutingBucket::range)
            .collect::<Vec<_>>();

        assert!(!table.record_bucket_refresh(ranges[0], 0, 200));
        assert_eq!(table.buckets()[0].last_changed_at(), Some(100));
        assert!(table.record_bucket_refresh(ranges[0], 1, 300));
        assert_eq!(table.buckets()[0].last_changed_at(), Some(300));
        assert_eq!(table.buckets()[1].last_changed_at(), Some(100));
        assert!(!table.record_bucket_refresh(BucketRange::root(), 1, 400));
    }

    #[test]
    fn closest_nodes_are_good_and_ordered_by_full_xor_distance() {
        let mut table = RoutingTable::new([0xff; 20]);
        table.insert(good_node_with_distance(3), 100);
        table.insert(good_node_with_distance(1), 100);
        table.insert(good_node_with_distance(2), 100);
        table.insert(numbered_node(4), 100);
        let mut bad = good_node_with_distance(5);
        bad.record_query_failure();
        bad.record_query_failure();
        table.insert(bad, 100);

        let ids: Vec<_> = table
            .closest_good_nodes([0; 20], 100)
            .into_iter()
            .map(|node| node.id)
            .collect();

        assert_eq!(
            ids,
            vec![
                good_node_with_distance(1).id,
                good_node_with_distance(2).id,
                good_node_with_distance(3).id,
            ]
        );
    }

    #[test]
    fn closest_nodes_returns_at_most_k_results() {
        let mut table = RoutingTable::new([0xff; 20]);
        for distance in 1..=4 {
            table.insert(good_node_with_distance(distance), 100);
        }
        for distance in 1..=4 {
            let mut node = good_node_with_distance(distance);
            node.id[0] = 0x80;
            table.insert(node, 100);
        }
        table.insert(good_node_with_distance(5), 100);

        let nodes = table.closest_good_nodes([0; 20], 100);

        assert_eq!(nodes.len(), BUCKET_SIZE);
        assert_eq!(nodes[0].id, good_node_with_distance(1).id);
        assert_eq!(nodes[BUCKET_SIZE - 1].id[0], 0x80);
        assert_eq!(nodes[BUCKET_SIZE - 1].id[19], 3);
    }
}
