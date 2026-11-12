// SPDX-License-Identifier: MIT OR Apache-2.0
//! Stable checksums for DEBS EMA and crossover outputs.

use super::*;

pub(super) fn update_checksum(checksum: &mut u64, output: &DebsOutput) {
    if *checksum == 0 {
        *checksum = 0xcbf2_9ce4_8422_2325;
    }
    for byte in output
        .symbol
        .bytes()
        .chain(std::iter::once(0xff))
        .chain(output.window_start_ms.to_le_bytes())
        .chain(output.window_end_ms.to_le_bytes())
        .chain(output.closing_price.to_bits().to_le_bytes())
        .chain(output.ema_38.to_bits().to_le_bytes())
        .chain(output.ema_100.to_bits().to_le_bytes())
        .chain(advice_bytes(output.latest_advice.map(|advice| advice.kind)))
    {
        *checksum ^= u64::from(byte);
        *checksum = checksum.wrapping_mul(0x0000_0100_0000_01b3);
    }
    for advice in &output.recent_advices {
        for byte in advice_bytes(Some(advice.kind)).chain(advice.timestamp_ms.to_le_bytes()) {
            *checksum ^= u64::from(byte);
            *checksum = checksum.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

fn advice_bytes(kind: Option<AdviceKind>) -> impl Iterator<Item = u8> {
    let code: u8 = kind.map_or(0, |kind| match kind {
        AdviceKind::Buy => 1,
        AdviceKind::Sell => 2,
    });
    code.to_le_bytes().into_iter()
}
