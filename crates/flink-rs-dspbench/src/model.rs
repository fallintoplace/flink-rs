// SPDX-License-Identifier: MIT OR Apache-2.0
//! Parser and score calculation for the DSPBench transition model.

use std::collections::HashMap;

/// A Markov transition model used by DSPBench fraud detection.
#[derive(Clone, Debug)]
pub struct MarkovModel {
    states: Vec<String>,
    state_indexes: HashMap<String, usize>,
    transitions: Vec<Vec<f64>>,
}

impl MarkovModel {
    /// Parses a header of state names followed by a square transition matrix.
    pub fn parse(input: &str) -> Result<Self, String> {
        let mut lines = input.lines().filter(|line| !line.trim().is_empty());
        let states = lines
            .next()
            .ok_or_else(|| "Markov model has no state header".to_owned())?
            .split(',')
            .map(|state| state.trim().to_owned())
            .collect::<Vec<_>>();
        if states.is_empty() || states.iter().any(String::is_empty) {
            return Err("Markov model state header contains an empty state".to_owned());
        }

        let mut state_indexes = HashMap::with_capacity(states.len());
        for (index, state) in states.iter().enumerate() {
            if state_indexes.insert(state.clone(), index).is_some() {
                return Err(format!("Markov model repeats state {state:?}"));
            }
        }

        let mut transitions = Vec::with_capacity(states.len());
        for (row_index, line) in lines.enumerate() {
            let row = line
                .split(',')
                .map(|item| {
                    let value = item.trim().parse::<f64>().map_err(|error| {
                        format!("invalid transition at row {row_index}: {error}")
                    })?;
                    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
                        return Err(format!(
                            "transition at row {row_index} must be finite and between 0 and 1"
                        ));
                    }
                    Ok(value)
                })
                .collect::<Result<Vec<_>, String>>()?;
            if row.len() != states.len() {
                return Err(format!(
                    "transition row {row_index} has {} values; expected {}",
                    row.len(),
                    states.len()
                ));
            }
            let total = row.iter().sum::<f64>();
            if (total - 1.0).abs() > 1e-6 {
                return Err(format!(
                    "transition row {row_index} sums to {total}, expected 1"
                ));
            }
            transitions.push(row);
        }
        if transitions.len() != states.len() {
            return Err(format!(
                "Markov model has {} transition rows; expected {}",
                transitions.len(),
                states.len()
            ));
        }

        Ok(Self {
            states,
            state_indexes,
            transitions,
        })
    }

    /// Returns the ordered states from the model header.
    pub fn states(&self) -> &[String] {
        &self.states
    }

    /// Returns the model index for a state token.
    pub fn state_index(&self, state: &str) -> Option<usize> {
        self.state_indexes.get(state).copied()
    }

    /// Calculates DSPBench's local miss-probability score for a state sequence.
    ///
    /// Each transition contributes `1 - P(next | previous)` and the result is
    /// the arithmetic mean across adjacent pairs.
    pub fn miss_probability(&self, sequence: &[usize]) -> Result<f64, String> {
        if sequence.len() < 2 {
            return Err("a miss-probability score needs at least two states".to_owned());
        }
        let mut misses = 0.0;
        for pair in sequence.windows(2) {
            let Some(row) = self.transitions.get(pair[0]) else {
                return Err(format!("state index {} is outside the model", pair[0]));
            };
            let Some(probability) = row.get(pair[1]) else {
                return Err(format!("state index {} is outside the model", pair[1]));
            };
            misses += 1.0 - probability;
        }
        Ok(misses / (sequence.len() - 1) as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::MarkovModel;

    const MODEL: &str = "A,B\n0.75,0.25\n0.5,0.5\n";

    #[test]
    fn parses_transition_rows_and_scores_a_sequence() {
        let model = MarkovModel::parse(MODEL).unwrap();
        let a = model.state_index("A").unwrap();
        let b = model.state_index("B").unwrap();

        assert_eq!(model.states(), &["A", "B"]);
        assert!((model.miss_probability(&[a, b, a]).unwrap() - 0.625).abs() < 1e-12);
    }

    #[test]
    fn rejects_bad_dimensions_probabilities_and_unknown_indices() {
        assert!(MarkovModel::parse("A,B\n1\n").is_err());
        assert!(MarkovModel::parse("A\n1.1\n").is_err());
        assert!(MarkovModel::parse("A\n1\n0\n").is_err());
        assert!(
            MarkovModel::parse(MODEL)
                .unwrap()
                .miss_probability(&[0, 2])
                .is_err()
        );
    }
}
