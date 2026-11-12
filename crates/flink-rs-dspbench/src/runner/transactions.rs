// SPDX-License-Identifier: MIT OR Apache-2.0
//! Fraud transaction parsing and deterministic input generation.

use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Transaction {
    pub(super) entity_id: String,
    pub(super) state: String,
}

impl Transaction {
    pub(super) fn parse(line: &str, line_number: usize) -> Result<Self, String> {
        let mut fields = line.trim_end_matches(['\r', '\n']).split(',');
        let entity_id = fields.next().unwrap_or_default().trim();
        let transaction_id = fields.next().unwrap_or_default().trim();
        let state = fields.next().unwrap_or_default().trim();
        if entity_id.is_empty() || transaction_id.is_empty() || state.is_empty() {
            return Err(format!(
                "line {line_number}: expected three non-empty CSV fields"
            ));
        }
        if fields.next().is_some() {
            return Err(format!(
                "line {line_number}: expected exactly three CSV fields"
            ));
        }
        Ok(Self {
            entity_id: entity_id.to_owned(),
            state: state.to_owned(),
        })
    }
}

pub(super) fn read_transactions(
    path: &PathBuf,
    max_records: Option<usize>,
) -> Result<Vec<Transaction>, Box<dyn Error>> {
    let file = File::open(path)?;
    let mut transactions = Vec::new();
    for (index, line) in BufReader::new(file).lines().enumerate() {
        if max_records.is_some_and(|limit| transactions.len() >= limit) {
            break;
        }
        let line = line?;
        transactions.push(Transaction::parse(&line, index + 1).map_err(invalid_input)?);
    }
    Ok(transactions)
}

pub(super) fn generate_transactions(
    count: usize,
    model: &MarkovModel,
) -> Result<Vec<Transaction>, String> {
    let normal = model.state_index("MNN").unwrap_or(0);
    let unusual = model
        .state_index("HHS")
        .unwrap_or_else(|| model.states().len().saturating_sub(1));
    let normal = model
        .states()
        .get(normal)
        .ok_or_else(|| "Markov model has no states".to_owned())?;
    let unusual = model
        .states()
        .get(unusual)
        .ok_or_else(|| "Markov model has no states".to_owned())?;

    Ok((0..count)
        .map(|index| {
            let card_index = index % 64;
            let per_card_index = index / 64;
            let state = if per_card_index % 64 < 32 {
                normal
            } else {
                unusual
            };
            Transaction {
                entity_id: format!("card-{card_index:04}"),
                state: state.clone(),
            }
        })
        .collect())
}
