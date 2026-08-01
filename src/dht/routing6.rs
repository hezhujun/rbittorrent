use std::net::SocketAddrV6;

use super::id::compare_distance;
use super::krpc::NodeId;
use super::routing::{
    BAD_NODE_FAILURE_COUNT, BUCKET_REFRESH_INTERVAL_SECONDS, BUCKET_SIZE, BucketRange,
    BucketRefreshPlan, GOOD_NODE_WINDOW_SECONDS, NodeHealth, RoutingTableInsertResult,
};

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DhtNode6 {
    pub id: NodeId,
    pub address: SocketAddrV6,
    pub last_responded_at: Option<u64>,
    pub last_queried_us_at: Option<u64>,
    pub failed_queries: u8,
}

impl DhtNode6 {
    pub fn new(id: NodeId, address: SocketAddrV6) -> Self {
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

    fn record_response(&mut self, now_seconds: u64) {
        self.last_responded_at = Some(now_seconds);
        self.failed_queries = 0;
    }

    fn record_query_from_node(&mut self, now_seconds: u64) {
        self.last_queried_us_at = Some(now_seconds);
    }

    fn record_query_failure(&mut self) {
        self.failed_queries = self.failed_queries.saturating_add(1);
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RoutingBucket6 {
    range: BucketRange,
    nodes: Vec<DhtNode6>,
    last_changed_at: Option<u64>,
}

impl RoutingBucket6 {
    pub fn range(&self) -> BucketRange {
        self.range
    }

    pub fn nodes(&self) -> &[DhtNode6] {
        &self.nodes
    }

    pub fn last_changed_at(&self) -> Option<u64> {
        self.last_changed_at
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RoutingTable6 {
    local_id: NodeId,
    buckets: Vec<RoutingBucket6>,
}

impl RoutingTable6 {
    pub fn new(local_id: NodeId) -> Self {
        Self {
            local_id,
            buckets: vec![RoutingBucket6 {
                range: BucketRange::root(),
                nodes: Vec::new(),
                last_changed_at: None,
            }],
        }
    }

    pub fn buckets(&self) -> &[RoutingBucket6] {
        &self.buckets
    }

    pub fn stale_buckets(&self, now_seconds: u64) -> Vec<&RoutingBucket6> {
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
                target: bucket.range.refresh_target_from_entropy(next_entropy()),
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

    pub fn record_response_from(
        &mut self,
        id: NodeId,
        address: SocketAddrV6,
        now_seconds: u64,
    ) -> RoutingTableInsertResult {
        if id == self.local_id {
            return RoutingTableInsertResult::IgnoredLocalNode;
        }
        if let Some(node) = self
            .buckets
            .iter_mut()
            .flat_map(|bucket| bucket.nodes.iter_mut())
            .find(|node| node.id == id)
        {
            node.address = address;
            node.record_response(now_seconds);
            return RoutingTableInsertResult::Updated;
        }
        let mut node = DhtNode6::new(id, address);
        node.record_response(now_seconds);
        self.insert(node, now_seconds)
    }

    pub fn record_query(
        &mut self,
        id: NodeId,
        address: SocketAddrV6,
        now_seconds: u64,
    ) -> RoutingTableInsertResult {
        if id == self.local_id {
            return RoutingTableInsertResult::IgnoredLocalNode;
        }
        if let Some(node) = self
            .buckets
            .iter_mut()
            .flat_map(|bucket| bucket.nodes.iter_mut())
            .find(|node| node.id == id)
        {
            node.address = address;
            node.record_query_from_node(now_seconds);
            return RoutingTableInsertResult::Updated;
        }
        let mut node = DhtNode6::new(id, address);
        node.record_query_from_node(now_seconds);
        self.insert(node, now_seconds)
    }

    pub fn record_query_failure(&mut self, id: NodeId) -> bool {
        let Some(node) = self
            .buckets
            .iter_mut()
            .flat_map(|bucket| bucket.nodes.iter_mut())
            .find(|node| node.id == id)
        else {
            return false;
        };
        node.record_query_failure();
        true
    }

    pub fn closest_good_nodes(&self, target: NodeId, now_seconds: u64) -> Vec<&DhtNode6> {
        let mut nodes: Vec<_> = self
            .buckets
            .iter()
            .flat_map(|bucket| &bucket.nodes)
            .filter(|node| node.health_at(now_seconds) == NodeHealth::Good)
            .collect();
        nodes.sort_by(|left, right| compare_distance(target, left.id, right.id));
        nodes.truncate(BUCKET_SIZE);
        nodes
    }

    pub fn good_nodes(&self, now_seconds: u64) -> Vec<&DhtNode6> {
        let mut nodes: Vec<_> = self
            .buckets
            .iter()
            .flat_map(|bucket| &bucket.nodes)
            .filter(|node| node.health_at(now_seconds) == NodeHealth::Good)
            .collect();
        nodes.sort_by_key(|node| (node.id, node.address));
        nodes
    }

    fn insert(&mut self, node: DhtNode6, now_seconds: u64) -> RoutingTableInsertResult {
        loop {
            let bucket_index = self
                .buckets
                .iter()
                .position(|bucket| bucket.range.contains(node.id))
                .expect("IPv6 routing buckets must cover the node ID space");
            let bucket = &mut self.buckets[bucket_index];
            if bucket.nodes.len() < BUCKET_SIZE {
                bucket.nodes.push(node);
                bucket.last_changed_at = Some(now_seconds);
                return RoutingTableInsertResult::Added;
            }
            if let Some(node_index) = bucket
                .nodes
                .iter()
                .position(|existing| existing.health_at(now_seconds) == NodeHealth::Bad)
            {
                let id = bucket.nodes[node_index].id;
                bucket.nodes[node_index] = node;
                bucket.last_changed_at = Some(now_seconds);
                return RoutingTableInsertResult::ReplacedBad { id };
            }
            let range = bucket.range;
            if !range.contains(self.local_id) {
                return RoutingTableInsertResult::DiscardedFull;
            }
            let Some((left_range, right_range)) = range.split() else {
                return RoutingTableInsertResult::DiscardedFull;
            };
            let existing_nodes = std::mem::take(&mut bucket.nodes);
            let mut left = RoutingBucket6 {
                range: left_range,
                nodes: Vec::new(),
                last_changed_at: Some(now_seconds),
            };
            let mut right = RoutingBucket6 {
                range: right_range,
                nodes: Vec::new(),
                last_changed_at: Some(now_seconds),
            };
            for existing in existing_nodes {
                if left.range.contains(existing.id) {
                    left.nodes.push(existing);
                } else {
                    right.nodes.push(existing);
                }
            }
            self.buckets
                .splice(bucket_index..=bucket_index, [left, right]);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use super::*;

    fn address(port: u16) -> SocketAddrV6 {
        SocketAddrV6::new(Ipv6Addr::LOCALHOST, port, 0, 0)
    }

    fn all_nodes(table: &RoutingTable6) -> Vec<&DhtNode6> {
        table
            .buckets()
            .iter()
            .flat_map(RoutingBucket6::nodes)
            .collect()
    }

    #[test]
    fn responses_add_good_nodes_and_update_existing_address() {
        let mut table = RoutingTable6::new([0; 20]);

        assert_eq!(
            table.record_response_from([1; 20], address(6881), 10),
            RoutingTableInsertResult::Added
        );
        assert_eq!(all_nodes(&table)[0].health_at(10), NodeHealth::Good);
        assert_eq!(
            table.record_response_from([1; 20], address(6882), 11),
            RoutingTableInsertResult::Updated
        );
        assert_eq!(all_nodes(&table).len(), 1);
        assert_eq!(all_nodes(&table)[0].address, address(6882));
    }

    #[test]
    fn closest_nodes_include_only_good_nodes_in_xor_order() {
        let mut table = RoutingTable6::new([9; 20]);
        let mut far = [0; 20];
        far[19] = 8;
        let mut near = [0; 20];
        near[19] = 2;
        table.record_response_from(far, address(6881), 10);
        table.record_response_from(near, address(6882), 10);
        table.record_query([3; 20], address(6883), 10);

        assert_eq!(
            table
                .closest_good_nodes([0; 20], 10)
                .into_iter()
                .map(|node| node.id)
                .collect::<Vec<_>>(),
            [near, far]
        );
    }

    #[test]
    fn full_bucket_replaces_bad_node_but_keeps_live_nodes() {
        let mut table = RoutingTable6::new([0; 20]);
        for number in 1..=BUCKET_SIZE as u8 {
            table.record_response_from([number; 20], address(6000 + u16::from(number)), 10);
        }
        table.record_query_failure([4; 20]);
        table.record_query_failure([4; 20]);

        assert_eq!(
            table.record_response_from([9; 20], address(6009), 11),
            RoutingTableInsertResult::ReplacedBad { id: [4; 20] }
        );
        assert_eq!(all_nodes(&table).len(), BUCKET_SIZE);
        assert!(all_nodes(&table).iter().any(|node| node.id == [9; 20]));
    }

    #[test]
    fn local_node_is_ignored() {
        let mut table = RoutingTable6::new([1; 20]);
        assert_eq!(
            table.record_response_from([1; 20], address(6881), 10),
            RoutingTableInsertResult::IgnoredLocalNode
        );
        assert!(all_nodes(&table).is_empty());
    }

    #[test]
    fn full_local_bucket_splits_and_redistributes_nodes() {
        let mut table = RoutingTable6::new([0; 20]);
        for number in 1..=BUCKET_SIZE as u8 {
            let mut id = [number; 20];
            id[0] = 0x80;
            table.record_response_from(id, address(6000 + u16::from(number)), 10);
        }
        let mut local_half = [1; 20];
        local_half[0] = 0x01;

        assert_eq!(
            table.record_response_from(local_half, address(6010), 10),
            RoutingTableInsertResult::Added
        );
        assert_eq!(table.buckets().len(), 2);
        assert_eq!(table.buckets()[0].range().prefix_len(), 1);
        assert_eq!(table.buckets()[0].nodes().len(), 1);
        assert_eq!(table.buckets()[1].nodes().len(), BUCKET_SIZE);
    }

    #[test]
    fn successive_split_uses_the_next_id_bit() {
        let mut table = RoutingTable6::new([0; 20]);
        for number in 1..=BUCKET_SIZE as u8 {
            let mut id = [number; 20];
            id[0] = 0x80;
            table.record_response_from(id, address(6000 + u16::from(number)), 10);
        }
        let mut local_quarter = [1; 20];
        local_quarter[0] = 0x01;
        table.record_response_from(local_quarter, address(6010), 10);
        for number in 1..=7_u8 {
            let mut id = [number; 20];
            id[0] = 0x40 | number;
            table.record_response_from(id, address(6100 + u16::from(number)), 10);
        }
        let mut another_local_quarter = [2; 20];
        another_local_quarter[0] = 0x02;

        assert_eq!(
            table.record_response_from(another_local_quarter, address(6200), 10),
            RoutingTableInsertResult::Added
        );
        assert_eq!(table.buckets().len(), 3);
        assert_eq!(table.buckets()[0].range().prefix_len(), 2);
        assert_eq!(table.buckets()[1].range().prefix_len(), 2);
        assert_eq!(table.buckets()[2].range().prefix_len(), 1);
    }

    #[test]
    fn full_bucket_away_from_local_id_is_not_split() {
        let mut table = RoutingTable6::new([0; 20]);
        for number in 1..=BUCKET_SIZE as u8 {
            let mut id = [number; 20];
            id[0] = 0x80;
            table.record_response_from(id, address(6000 + u16::from(number)), 10);
        }
        let mut local_half = [1; 20];
        local_half[0] = 0x01;
        table.record_response_from(local_half, address(6010), 10);
        let mut extra_remote = [9; 20];
        extra_remote[0] = 0x80;

        assert_eq!(
            table.record_response_from(extra_remote, address(6200), 10),
            RoutingTableInsertResult::DiscardedFull
        );
        assert_eq!(table.buckets().len(), 2);
    }

    #[test]
    fn stale_bucket_refresh_plans_keep_targets_inside_the_bucket_range() {
        let mut table = RoutingTable6::new([0; 20]);
        table.record_response_from([1; 20], address(6881), 100);

        assert!(
            table
                .stale_buckets(100 + BUCKET_REFRESH_INTERVAL_SECONDS - 1)
                .is_empty()
        );
        let plans =
            table.plan_stale_bucket_refreshes(100 + BUCKET_REFRESH_INTERVAL_SECONDS, || [0xff; 20]);

        assert_eq!(plans.len(), 1);
        assert!(plans[0].range.contains(plans[0].target));
        assert_eq!(table.buckets()[0].last_changed_at(), Some(100));
    }

    #[test]
    fn successful_refresh_updates_only_an_existing_exact_bucket_range() {
        let mut table = RoutingTable6::new([0; 20]);
        table.record_response_from([1; 20], address(6881), 100);
        let range = table.buckets()[0].range();

        assert!(!table.record_bucket_refresh(range, 0, 200));
        assert_eq!(table.buckets()[0].last_changed_at(), Some(100));
        assert!(table.record_bucket_refresh(range, 1, 300));
        assert_eq!(table.buckets()[0].last_changed_at(), Some(300));

        let missing_range = range.split().unwrap().0;
        assert!(!table.record_bucket_refresh(missing_range, 1, 400));
        assert_eq!(table.buckets()[0].last_changed_at(), Some(300));
    }
}
