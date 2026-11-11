//! Key-group ranges and subtask assignment for partitioned keyed state.

use std::fmt;

/// Maximum key-group count supported by Flink's key-group range arithmetic.
pub const MAX_KEY_GROUP_COUNT: usize = i16::MAX as usize + 1;

/// Maps 32-bit key hashes to Flink-style key groups and operator subtasks.
///
/// The key hash is mixed with Flink's Murmur hash before it is assigned to a
/// key group. Computing a hash from a Rust key value is intentionally separate:
/// the caller must choose and preserve that hash across the lifetime of state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyGroupPartitioning {
    parallelism: usize,
    max_parallelism: usize,
}

impl KeyGroupPartitioning {
    /// Creates a key-group assignment for the current and maximum parallelism.
    pub fn new(
        parallelism: usize,
        max_parallelism: usize,
    ) -> Result<Self, KeyGroupPartitioningError> {
        if parallelism == 0 || parallelism > MAX_KEY_GROUP_COUNT {
            return Err(KeyGroupPartitioningError::InvalidParallelism { parallelism });
        }
        if max_parallelism == 0 || max_parallelism > MAX_KEY_GROUP_COUNT {
            return Err(KeyGroupPartitioningError::InvalidMaxParallelism { max_parallelism });
        }
        if parallelism > max_parallelism {
            return Err(KeyGroupPartitioningError::MaxParallelismBelowParallelism {
                parallelism,
                max_parallelism,
            });
        }

        Ok(Self {
            parallelism,
            max_parallelism,
        })
    }

    /// Creates a key-group assignment using Flink's default maximum parallelism.
    pub fn with_default_max_parallelism(
        parallelism: usize,
    ) -> Result<Self, KeyGroupPartitioningError> {
        if parallelism == 0 || parallelism > MAX_KEY_GROUP_COUNT {
            return Err(KeyGroupPartitioningError::InvalidParallelism { parallelism });
        }

        let scale_up_target = parallelism + parallelism / 2;
        let rounded = scale_up_target
            .checked_next_power_of_two()
            .unwrap_or(MAX_KEY_GROUP_COUNT);
        let max_parallelism = rounded.clamp(128, MAX_KEY_GROUP_COUNT);
        Self::new(parallelism, max_parallelism)
    }

    /// Returns the current operator parallelism.
    pub const fn parallelism(self) -> usize {
        self.parallelism
    }

    /// Returns the number of stable key groups.
    pub const fn max_parallelism(self) -> usize {
        self.max_parallelism
    }

    /// Assigns an already-computed 32-bit key hash to a key group.
    pub fn key_group_for_hash(self, key_hash: i32) -> usize {
        self.assignment_for_hash(key_hash).key_group
    }

    /// Assigns an already-computed 32-bit key hash to an operator subtask.
    pub fn subtask_for_hash(self, key_hash: i32) -> usize {
        self.assignment_for_hash(key_hash).subtask
    }

    /// Returns both the stable key group and its current subtask for a key hash.
    pub fn assignment_for_hash(self, key_hash: i32) -> KeyGroupAssignment {
        let key_group = (murmur_hash(key_hash) as usize) % self.max_parallelism;
        KeyGroupAssignment {
            key_group,
            subtask: self.owner_for_key_group(key_group),
        }
    }

    /// Returns the operator subtask that owns a key group.
    pub fn subtask_for_key_group(
        self,
        key_group: usize,
    ) -> Result<usize, KeyGroupPartitioningError> {
        if key_group >= self.max_parallelism {
            return Err(KeyGroupPartitioningError::InvalidKeyGroup {
                key_group,
                max_parallelism: self.max_parallelism,
            });
        }

        Ok(self.owner_for_key_group(key_group))
    }

    fn owner_for_key_group(self, key_group: usize) -> usize {
        key_group * self.parallelism / self.max_parallelism
    }

    /// Returns the inclusive key-group range owned by a subtask.
    pub fn key_group_range(
        self,
        subtask: usize,
    ) -> Result<KeyGroupRange, KeyGroupPartitioningError> {
        if subtask >= self.parallelism {
            return Err(KeyGroupPartitioningError::InvalidSubtaskIndex {
                subtask,
                parallelism: self.parallelism,
            });
        }

        let start = (subtask * self.max_parallelism).div_ceil(self.parallelism);
        let end = ((subtask + 1) * self.max_parallelism - 1) / self.parallelism;
        Ok(KeyGroupRange { start, end })
    }
}

/// Key group and current subtask selected for one key hash.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyGroupAssignment {
    key_group: usize,
    subtask: usize,
}

impl KeyGroupAssignment {
    /// Returns the stable key-group identifier.
    pub const fn key_group(self) -> usize {
        self.key_group
    }

    /// Returns the current operator subtask that owns the key group.
    pub const fn subtask(self) -> usize {
        self.subtask
    }
}

/// Inclusive range of key-group identifiers owned by one subtask.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyGroupRange {
    start: usize,
    end: usize,
}

impl KeyGroupRange {
    /// Returns the first key group in the range.
    pub const fn start(self) -> usize {
        self.start
    }

    /// Returns the last key group in the range.
    pub const fn end(self) -> usize {
        self.end
    }

    /// Returns the number of key groups in the range.
    pub const fn key_group_count(self) -> usize {
        self.end - self.start + 1
    }

    /// Returns whether the range contains a key group.
    pub const fn contains(self, key_group: usize) -> bool {
        self.start <= key_group && key_group <= self.end
    }
}

/// Invalid key-group parallelism or index supplied to [`KeyGroupPartitioning`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyGroupPartitioningError {
    /// Current parallelism must be positive and no greater than the supported maximum.
    InvalidParallelism {
        /// The invalid current parallelism.
        parallelism: usize,
    },
    /// Maximum parallelism must be within `1..=MAX_KEY_GROUP_COUNT`.
    InvalidMaxParallelism {
        /// The invalid maximum parallelism.
        max_parallelism: usize,
    },
    /// Current parallelism cannot exceed maximum parallelism.
    MaxParallelismBelowParallelism {
        /// The current operator parallelism.
        parallelism: usize,
        /// The configured maximum parallelism.
        max_parallelism: usize,
    },
    /// Key-group identifier is outside the configured range.
    InvalidKeyGroup {
        /// The invalid key-group identifier.
        key_group: usize,
        /// The number of configured key groups.
        max_parallelism: usize,
    },
    /// Subtask index is outside the configured range.
    InvalidSubtaskIndex {
        /// The invalid subtask index.
        subtask: usize,
        /// The configured current parallelism.
        parallelism: usize,
    },
}

impl fmt::Display for KeyGroupPartitioningError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidParallelism { parallelism } => {
                write!(
                    formatter,
                    "parallelism must be in 1..={MAX_KEY_GROUP_COUNT}, found {parallelism}"
                )
            }
            Self::InvalidMaxParallelism { max_parallelism } => write!(
                formatter,
                "maximum parallelism must be in 1..={MAX_KEY_GROUP_COUNT}, found {max_parallelism}"
            ),
            Self::MaxParallelismBelowParallelism {
                parallelism,
                max_parallelism,
            } => write!(
                formatter,
                "maximum parallelism {max_parallelism} is below parallelism {parallelism}"
            ),
            Self::InvalidKeyGroup {
                key_group,
                max_parallelism,
            } => write!(
                formatter,
                "key group {key_group} is outside 0..{max_parallelism}"
            ),
            Self::InvalidSubtaskIndex {
                subtask,
                parallelism,
            } => write!(formatter, "subtask {subtask} is outside 0..{parallelism}"),
        }
    }
}

impl std::error::Error for KeyGroupPartitioningError {}

fn murmur_hash(code: i32) -> i32 {
    let mut code = code
        .wrapping_mul(0xcc9e_2d51_u32 as i32)
        .rotate_left(15)
        .wrapping_mul(0x1b87_3593);
    code = code
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe654_6b64_u32 as i32);
    code ^= 4;

    let mut mixed = code as u32;
    mixed ^= mixed >> 16;
    mixed = mixed.wrapping_mul(0x85eb_ca6b);
    mixed ^= mixed >> 13;
    mixed = mixed.wrapping_mul(0xc2b2_ae35);
    mixed ^= mixed >> 16;
    let mixed = mixed as i32;

    if mixed >= 0 {
        mixed
    } else if mixed != i32::MIN {
        -mixed
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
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
}
