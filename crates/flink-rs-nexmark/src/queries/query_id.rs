// SPDX-License-Identifier: MIT OR Apache-2.0
//! Numbered Nexmark query identifiers and parsing.

/// One of the 13 numbered Nexmark queries.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum NexmarkQuery {
    /// Q0: pass-through.
    Q0,
    /// Q1: currency conversion.
    Q1,
    /// Q2: bid selection.
    Q2,
    /// Q3: local item suggestion.
    Q3,
    /// Q4: average price by category.
    Q4,
    /// Q5: hot items.
    Q5,
    /// Q6: average selling price by seller.
    Q6,
    /// Q7: highest bid.
    Q7,
    /// Q8: monitor new users.
    Q8,
    /// Q9: winning bids.
    Q9,
    /// Q10: log events.
    Q10,
    /// Q11: user sessions.
    Q11,
    /// Q12: processing-time windows.
    Q12,
}

impl NexmarkQuery {
    /// All numbered queries in ascending order.
    pub const ALL: [Self; 13] = [
        Self::Q0,
        Self::Q1,
        Self::Q2,
        Self::Q3,
        Self::Q4,
        Self::Q5,
        Self::Q6,
        Self::Q7,
        Self::Q8,
        Self::Q9,
        Self::Q10,
        Self::Q11,
        Self::Q12,
    ];

    /// Returns the query number.
    pub const fn number(self) -> u8 {
        match self {
            Self::Q0 => 0,
            Self::Q1 => 1,
            Self::Q2 => 2,
            Self::Q3 => 3,
            Self::Q4 => 4,
            Self::Q5 => 5,
            Self::Q6 => 6,
            Self::Q7 => 7,
            Self::Q8 => 8,
            Self::Q9 => 9,
            Self::Q10 => 10,
            Self::Q11 => 11,
            Self::Q12 => 12,
        }
    }
}

impl std::fmt::Display for NexmarkQuery {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "q{}", self.number())
    }
}

impl std::str::FromStr for NexmarkQuery {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = value.trim().to_ascii_lowercase();
        let number = value.strip_prefix('q').unwrap_or(&value);
        match number.parse::<u8>() {
            Ok(number @ 0..=12) => Ok(Self::ALL[usize::from(number)]),
            _ => Err(format!(
                "unknown Nexmark query {value:?}; expected 0 through 12"
            )),
        }
    }
}
