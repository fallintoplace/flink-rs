// SPDX-License-Identifier: MIT OR Apache-2.0
//! Rolling keyed sums.

use super::*;

/// A numeric value supported by keyed sum operations.
///
/// Integer implementations wrap on overflow, matching Flink's primitive
/// integer sums. Floating-point implementations use the type's `+` operation.
pub trait SumValue: Copy + Send + Sync + 'static {
    /// Adds two values using the sum behavior for this type.
    fn add(self, other: Self) -> Self;
}

macro_rules! impl_wrapping_sum_value {
    ($($type:ty),+ $(,)?) => {
        $(
            impl SumValue for $type {
                fn add(self, other: Self) -> Self {
                    self.wrapping_add(other)
                }
            }
        )+
    };
}

impl_wrapping_sum_value!(
    i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize
);

impl SumValue for f32 {
    fn add(self, other: Self) -> Self {
        self + other
    }
}

impl SumValue for f64 {
    fn add(self, other: Self) -> Self {
        self + other
    }
}

impl<K, T> KeyedStream<K, T>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: SumValue,
{
    /// Emits a rolling sum of scalar values independently for each key.
    ///
    /// Each input emits the current total and keeps the input record's
    /// timestamp. Integer totals wrap on overflow.
    pub fn sum(&self) -> DataStream<T> {
        self.reduce(|previous, current| (*previous).add(*current))
    }
}

impl<K, T> KeyedStream<K, T>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    /// Emits the current record with a rolling sum written to one selected
    /// field, independently for each key.
    ///
    /// `selector` reads the numeric field. `update` copies or rebuilds the
    /// previous aggregate record with that field replaced by the new total.
    /// The first record for each key is emitted unchanged, as its selected
    /// value is the initial total. Other fields stay from the first record for
    /// that key, matching Flink's field-sum aggregation.
    pub fn sum_by<V, Selector, Update>(&self, selector: Selector, update: Update) -> DataStream<T>
    where
        V: SumValue,
        Selector: Fn(&T) -> V + Send + Sync + 'static,
        Update: Fn(&T, V) -> T + Send + Sync + 'static,
    {
        self.reduce(move |previous, current| {
            let total = selector(previous).add(selector(current));
            update(previous, total)
        })
    }

    /// Fallibly emits the current record with a rolling sum written to one
    /// selected field, independently for each key.
    ///
    /// Selector or update errors fail the operator and include the input
    /// record index. Integer totals wrap on overflow.
    pub fn try_sum_by<V, Selector, Update, SelectorError, UpdateError>(
        &self,
        selector: Selector,
        update: Update,
    ) -> DataStream<T>
    where
        V: SumValue,
        Selector: Fn(&T) -> Result<V, SelectorError> + Send + Sync + 'static,
        Update: Fn(&T, V) -> Result<T, UpdateError> + Send + Sync + 'static,
        SelectorError: fmt::Display,
        UpdateError: fmt::Display,
    {
        self.try_reduce(move |previous, current| {
            let previous_value = selector(previous).map_err(|error| error.to_string())?;
            let current_value = selector(current).map_err(|error| error.to_string())?;
            update(previous, previous_value.add(current_value)).map_err(|error| error.to_string())
        })
    }
}
