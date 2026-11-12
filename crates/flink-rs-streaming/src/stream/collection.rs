// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed collection sink handles and result-access errors.

use super::*;

/// Results produced by a [`DataStream::collect`] sink.
pub struct CollectionHandle<T> {
    pub(super) values: Arc<Mutex<Vec<T>>>,
    pub(super) node_id: StreamNodeId,
}

impl<T: Clone> CollectionHandle<T> {
    /// Returns a snapshot of collected values in record order.
    pub fn values(&self) -> Result<Vec<T>, CollectionError> {
        self.values
            .lock()
            .map(|values| values.clone())
            .map_err(|_| CollectionError::LockPoisoned)
    }

    /// Removes and returns the collected values.
    pub fn take(&self) -> Result<Vec<T>, CollectionError> {
        self.values
            .lock()
            .map(|mut values| std::mem::take(&mut *values))
            .map_err(|_| CollectionError::LockPoisoned)
    }

    /// Returns the number of collected values.
    pub fn len(&self) -> Result<usize, CollectionError> {
        self.values
            .lock()
            .map(|values| values.len())
            .map_err(|_| CollectionError::LockPoisoned)
    }

    /// Returns whether no values have been collected.
    pub fn is_empty(&self) -> Result<bool, CollectionError> {
        self.len().map(|length| length == 0)
    }

    /// Returns the node identifier of the collecting sink.
    pub const fn node_id(&self) -> StreamNodeId {
        self.node_id
    }
}

/// The collected-value handle could not access its result buffer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CollectionError {
    /// The result buffer mutex was poisoned by a panic.
    LockPoisoned,
}

impl fmt::Display for CollectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LockPoisoned => write!(formatter, "collection result lock is poisoned"),
        }
    }
}

impl std::error::Error for CollectionError {}
