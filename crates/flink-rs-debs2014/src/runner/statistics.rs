// SPDX-License-Identifier: MIT OR Apache-2.0
//! Order statistics and sliding medians used by DEBS 2014.

use std::cmp::Ordering;
use std::collections::{BTreeMap, VecDeque};

#[derive(Clone, Copy, Debug)]
pub(super) struct OrderedLoad(pub(super) f64);

impl PartialEq for OrderedLoad {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0) == Ordering::Equal
    }
}

impl Eq for OrderedLoad {}

impl PartialOrd for OrderedLoad {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedLoad {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Default)]
pub(super) struct OrderStatisticMultiset {
    root: Option<Box<OrderStatisticNode>>,
}

struct OrderStatisticNode {
    value: OrderedLoad,
    count: u64,
    subtree_count: u64,
    priority: u64,
    left: Option<Box<Self>>,
    right: Option<Box<Self>>,
}

impl OrderStatisticMultiset {
    pub(super) fn len(&self) -> u64 {
        subtree_count(&self.root)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.root.is_none()
    }

    pub(super) fn insert(&mut self, value: OrderedLoad) {
        self.root = Some(insert_order_statistic(self.root.take(), value));
    }

    pub(super) fn remove(&mut self, value: OrderedLoad) -> bool {
        let (root, removed) = remove_order_statistic(self.root.take(), value);
        self.root = root;
        removed
    }

    pub(super) fn select(&self, rank: u64) -> Option<OrderedLoad> {
        select_order_statistic(&self.root, rank)
    }

    pub(super) fn median(&self) -> Option<f64> {
        let count = self.len();
        if count == 0 {
            return None;
        }
        let upper = self.select(count / 2)?.0;
        Some(if count % 2 == 0 {
            (self.select(count / 2 - 1)?.0 + upper) / 2.0
        } else {
            upper
        })
    }

    pub(super) fn count_greater_than(&self, value: OrderedLoad) -> u64 {
        count_greater_than(&self.root, value)
    }
}

impl OrderStatisticNode {
    fn new(value: OrderedLoad) -> Self {
        Self {
            value,
            count: 1,
            subtree_count: 1,
            priority: order_statistic_priority(value),
            left: None,
            right: None,
        }
    }

    fn refresh(&mut self) {
        self.subtree_count = self
            .count
            .saturating_add(subtree_count(&self.left))
            .saturating_add(subtree_count(&self.right));
    }
}

fn subtree_count(node: &Option<Box<OrderStatisticNode>>) -> u64 {
    node.as_ref().map_or(0, |node| node.subtree_count)
}

fn insert_order_statistic(
    node: Option<Box<OrderStatisticNode>>,
    value: OrderedLoad,
) -> Box<OrderStatisticNode> {
    let Some(mut node) = node else {
        return Box::new(OrderStatisticNode::new(value));
    };

    match value.cmp(&node.value) {
        Ordering::Equal => node.count = node.count.saturating_add(1),
        Ordering::Less => {
            node.left = Some(insert_order_statistic(node.left.take(), value));
            if has_higher_priority(node.left.as_ref().unwrap(), &node) {
                node = rotate_order_statistic_right(node);
            }
        }
        Ordering::Greater => {
            node.right = Some(insert_order_statistic(node.right.take(), value));
            if has_higher_priority(node.right.as_ref().unwrap(), &node) {
                node = rotate_order_statistic_left(node);
            }
        }
    }
    node.refresh();
    node
}

fn remove_order_statistic(
    node: Option<Box<OrderStatisticNode>>,
    value: OrderedLoad,
) -> (Option<Box<OrderStatisticNode>>, bool) {
    let Some(mut node) = node else {
        return (None, false);
    };

    match value.cmp(&node.value) {
        Ordering::Less => {
            let (left, removed) = remove_order_statistic(node.left.take(), value);
            node.left = left;
            if removed {
                node.refresh();
            }
            (Some(node), removed)
        }
        Ordering::Greater => {
            let (right, removed) = remove_order_statistic(node.right.take(), value);
            node.right = right;
            if removed {
                node.refresh();
            }
            (Some(node), removed)
        }
        Ordering::Equal if node.count > 1 => {
            node.count -= 1;
            node.refresh();
            (Some(node), true)
        }
        Ordering::Equal => (
            merge_order_statistic(node.left.take(), node.right.take()),
            true,
        ),
    }
}

fn merge_order_statistic(
    left: Option<Box<OrderStatisticNode>>,
    right: Option<Box<OrderStatisticNode>>,
) -> Option<Box<OrderStatisticNode>> {
    match (left, right) {
        (None, right) => right,
        (left, None) => left,
        (Some(mut left), Some(mut right)) => {
            if has_higher_priority(&left, &right) {
                left.right = merge_order_statistic(left.right.take(), Some(right));
                left.refresh();
                Some(left)
            } else {
                right.left = merge_order_statistic(Some(left), right.left.take());
                right.refresh();
                Some(right)
            }
        }
    }
}

fn select_order_statistic(
    node: &Option<Box<OrderStatisticNode>>,
    rank: u64,
) -> Option<OrderedLoad> {
    let node = node.as_ref()?;
    let left_count = subtree_count(&node.left);
    if rank < left_count {
        select_order_statistic(&node.left, rank)
    } else if rank < left_count.saturating_add(node.count) {
        Some(node.value)
    } else {
        select_order_statistic(
            &node.right,
            rank.saturating_sub(left_count).saturating_sub(node.count),
        )
    }
}

fn count_greater_than(node: &Option<Box<OrderStatisticNode>>, value: OrderedLoad) -> u64 {
    let Some(node) = node else {
        return 0;
    };
    if node.value.0 > value.0 {
        subtree_count(&node.right)
            .saturating_add(node.count)
            .saturating_add(count_greater_than(&node.left, value))
    } else {
        count_greater_than(&node.right, value)
    }
}

fn has_higher_priority(left: &OrderStatisticNode, right: &OrderStatisticNode) -> bool {
    left.priority > right.priority || (left.priority == right.priority && left.value < right.value)
}

fn rotate_order_statistic_right(mut root: Box<OrderStatisticNode>) -> Box<OrderStatisticNode> {
    let mut child = root.left.take().expect("rotation requires a left child");
    root.left = child.right.take();
    root.refresh();
    child.right = Some(root);
    child.refresh();
    child
}

fn rotate_order_statistic_left(mut root: Box<OrderStatisticNode>) -> Box<OrderStatisticNode> {
    let mut child = root.right.take().expect("rotation requires a right child");
    root.right = child.left.take();
    root.refresh();
    child.left = Some(root);
    child.refresh();
    child
}

fn order_statistic_priority(value: OrderedLoad) -> u64 {
    let mut bits = value.0.to_bits().wrapping_add(0x9e37_79b9_7f4a_7c15);
    bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    bits ^ (bits >> 31)
}

#[derive(Default)]
pub(super) struct SlidingMedian {
    pub(super) values: VecDeque<(i64, OrderedLoad)>,
    lower: BTreeMap<OrderedLoad, u64>,
    upper: BTreeMap<OrderedLoad, u64>,
    pub(super) lower_len: usize,
    pub(super) upper_len: usize,
}

impl SlidingMedian {
    pub(super) fn push(&mut self, timestamp: i64, value: f64, window_seconds: i64) {
        self.expire(timestamp, window_seconds);
        let value = OrderedLoad(value);
        self.values.push_back((timestamp, value));
        self.insert(value);
    }

    pub(super) fn expire(&mut self, timestamp: i64, window_seconds: i64) {
        let cutoff = timestamp - window_seconds;
        while self
            .values
            .front()
            .is_some_and(|(event_timestamp, _)| *event_timestamp <= cutoff)
        {
            if let Some((_, expired)) = self.values.pop_front() {
                self.remove(expired);
            }
        }
    }

    pub(super) fn median(&self) -> Option<f64> {
        let count = self.lower_len + self.upper_len;
        if count == 0 {
            return None;
        }
        let lower_median = self.lower.last_key_value()?.0.0;
        if count % 2 == 1 {
            Some(lower_median)
        } else {
            let upper_median = self.upper.first_key_value()?.0.0;
            Some((lower_median + upper_median) / 2.0)
        }
    }

    pub(super) fn insert(&mut self, value: OrderedLoad) {
        if self
            .lower
            .last_key_value()
            .is_none_or(|(largest_lower, _)| value <= *largest_lower)
        {
            *self.lower.entry(value).or_default() += 1;
            self.lower_len += 1;
        } else {
            *self.upper.entry(value).or_default() += 1;
            self.upper_len += 1;
        }
        self.rebalance();
    }

    pub(super) fn remove(&mut self, value: OrderedLoad) {
        if remove_count(&mut self.lower, value) {
            self.lower_len -= 1;
        } else if remove_count(&mut self.upper, value) {
            self.upper_len -= 1;
        }
        self.rebalance();
    }

    fn rebalance(&mut self) {
        let target_lower = (self.lower_len + self.upper_len).div_ceil(2);
        while self.lower_len > target_lower {
            if let Some((value, count)) = self.lower.pop_last() {
                self.lower_len -= 1;
                self.upper_len += 1;
                add_count(&mut self.upper, value, 1);
                if count > 1 {
                    add_count(&mut self.lower, value, count - 1);
                }
            }
        }
        while self.lower_len < target_lower {
            if let Some((value, count)) = self.upper.pop_first() {
                self.upper_len -= 1;
                self.lower_len += 1;
                add_count(&mut self.lower, value, 1);
                if count > 1 {
                    add_count(&mut self.upper, value, count - 1);
                }
            }
        }
    }
}

fn add_count(counts: &mut BTreeMap<OrderedLoad, u64>, value: OrderedLoad, count: u64) {
    *counts.entry(value).or_default() += count;
}

fn remove_count(counts: &mut BTreeMap<OrderedLoad, u64>, value: OrderedLoad) -> bool {
    let Some(count) = counts.get_mut(&value) else {
        return false;
    };
    *count -= 1;
    if *count == 0 {
        counts.remove(&value);
    }
    true
}
