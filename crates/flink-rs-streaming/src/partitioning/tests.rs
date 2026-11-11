// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;

#[test]
fn key_groups_stay_stable_when_parallelism_changes() {
    let two_subtasks = KeyGroupPartitioning::new(2, 10).unwrap();
    let three_subtasks = KeyGroupPartitioning::new(3, 10).unwrap();

    for hash in [i32::MIN, -1, 0, 1, 42, i32::MAX] {
        let key_group = two_subtasks.key_group_for_hash(hash);
        assert_eq!(key_group, three_subtasks.key_group_for_hash(hash));
        assert!(key_group < 10);
    }
}

#[test]
fn key_hashes_match_flinks_murmur_key_group_vectors() {
    let partitioning = KeyGroupPartitioning::new(1, 128).unwrap();

    assert_eq!(partitioning.key_group_for_hash(i32::MIN), 108);
    assert_eq!(partitioning.key_group_for_hash(-1), 80);
    assert_eq!(partitioning.key_group_for_hash(0), 94);
    assert_eq!(partitioning.key_group_for_hash(1), 86);
    assert_eq!(partitioning.key_group_for_hash(42), 29);
    assert_eq!(partitioning.key_group_for_hash(i32::MAX), 62);
}

#[test]
fn key_group_ranges_cover_every_group_once() {
    let partitioning = KeyGroupPartitioning::new(3, 10).unwrap();
    let ranges = (0..partitioning.parallelism())
        .map(|subtask| partitioning.key_group_range(subtask).unwrap())
        .collect::<Vec<_>>();

    assert_eq!(ranges[0], KeyGroupRange { start: 0, end: 3 });
    assert_eq!(ranges[1], KeyGroupRange { start: 4, end: 6 });
    assert_eq!(ranges[2], KeyGroupRange { start: 7, end: 9 });

    for key_group in 0..partitioning.max_parallelism() {
        let owners = ranges
            .iter()
            .filter(|range| range.contains(key_group))
            .count();
        assert_eq!(owners, 1, "key group {key_group} must have one owner");
        let owner = partitioning
            .subtask_for_key_group(key_group)
            .expect("validated key group");
        assert!(ranges[owner].contains(key_group));
    }
}

#[test]
fn every_supported_parallelism_has_nonempty_contiguous_ranges() {
    let max_parallelism = 64;

    for parallelism in 1..=max_parallelism {
        let partitioning = KeyGroupPartitioning::new(parallelism, max_parallelism).unwrap();
        let ranges = (0..parallelism)
            .map(|subtask| partitioning.key_group_range(subtask).unwrap())
            .collect::<Vec<_>>();

        assert_eq!(ranges[0].start(), 0);
        assert_eq!(ranges.last().unwrap().end(), max_parallelism - 1);
        assert!(ranges.iter().all(|range| range.key_group_count() > 0));
        for adjacent in ranges.windows(2) {
            assert_eq!(adjacent[0].end() + 1, adjacent[1].start());
        }
    }
}

#[test]
fn rejects_invalid_parallelism_and_indexes() {
    assert_eq!(
        KeyGroupPartitioning::new(0, 1),
        Err(KeyGroupPartitioningError::InvalidParallelism { parallelism: 0 })
    );
    assert_eq!(
        KeyGroupPartitioning::new(1, 0),
        Err(KeyGroupPartitioningError::InvalidMaxParallelism { max_parallelism: 0 })
    );
    assert_eq!(
        KeyGroupPartitioning::new(2, 1),
        Err(KeyGroupPartitioningError::MaxParallelismBelowParallelism {
            parallelism: 2,
            max_parallelism: 1
        })
    );
    assert_eq!(
        KeyGroupPartitioning::new(MAX_KEY_GROUP_COUNT + 1, MAX_KEY_GROUP_COUNT),
        Err(KeyGroupPartitioningError::InvalidParallelism {
            parallelism: MAX_KEY_GROUP_COUNT + 1
        })
    );
    assert_eq!(
        KeyGroupPartitioning::new(1, MAX_KEY_GROUP_COUNT + 1),
        Err(KeyGroupPartitioningError::InvalidMaxParallelism {
            max_parallelism: MAX_KEY_GROUP_COUNT + 1
        })
    );

    let partitioning = KeyGroupPartitioning::new(2, 4).unwrap();
    assert_eq!(
        partitioning.subtask_for_key_group(4),
        Err(KeyGroupPartitioningError::InvalidKeyGroup {
            key_group: 4,
            max_parallelism: 4
        })
    );
    assert_eq!(
        partitioning.key_group_range(2),
        Err(KeyGroupPartitioningError::InvalidSubtaskIndex {
            subtask: 2,
            parallelism: 2
        })
    );
}

#[test]
fn default_max_parallelism_matches_flink_scale_up_rules() {
    assert_eq!(
        KeyGroupPartitioning::with_default_max_parallelism(1)
            .unwrap()
            .max_parallelism(),
        128
    );
    assert_eq!(
        KeyGroupPartitioning::with_default_max_parallelism(86)
            .unwrap()
            .max_parallelism(),
        256
    );
    assert_eq!(
        KeyGroupPartitioning::with_default_max_parallelism(MAX_KEY_GROUP_COUNT)
            .unwrap()
            .max_parallelism(),
        MAX_KEY_GROUP_COUNT
    );
    assert!(
        KeyGroupPartitioning::with_default_max_parallelism(MAX_KEY_GROUP_COUNT + 1).is_err()
    );
}

#[test]
fn key_hashes_assign_to_valid_subtasks() {
    let partitioning = KeyGroupPartitioning::new(7, 31).unwrap();

    for hash in i32::MIN..=i32::MIN + 10_000 {
        let subtask = partitioning.subtask_for_hash(hash);
        assert!(subtask < partitioning.parallelism());
    }
    for hash in i32::MAX - 10_000..=i32::MAX {
        let subtask = partitioning.subtask_for_hash(hash);
        assert!(subtask < partitioning.parallelism());
    }
}
