//! Raw-chunk payload forms of `ENC_PCO_V2`.
//!
//! Each column starts with a form byte:
//!
//! - timestamps: [`TS_REGULAR`] then the first timestamp and the step,
//!   8 bytes each, when every step is the same (scrapes on a fixed
//!   interval); [`TS_PCO`] then the pco stream otherwise.
//! - values: [`VAL_PCO`] then a pco f64 stream; or `VAL_DECIMAL + k`
//!   then a pco i64 stream of the values times `10^k`, used only when
//!   every value is exactly `n / 10^k` (bit for bit, checked with the
//!   decode expression) and the integer stream is smaller. Counters and
//!   gauges reported with a few decimals compress better as integers.

pub const TS_REGULAR: u8 = 0;
pub const TS_PCO: u8 = 1;
pub const VAL_PCO: u8 = 0;
/// `VAL_DECIMAL + k` for k in `0..=MAX_DECIMALS`.
pub const VAL_DECIMAL: u8 = 1;
pub const MAX_DECIMALS: u32 = 4;
/// Integers beyond 2^53 do not round-trip through f64.
const EXACT_INT: f64 = 9_007_199_254_740_992.0;

fn pco_bytes<T: pco::data_types::Number>(values: &[T], level: usize) -> Result<Vec<u8>, String> {
    let config = pco::ChunkConfig::default().with_compression_level(level);
    pco::standalone::simple_compress(values, &config).map_err(|err| err.to_string())
}

pub fn encode_timestamps(ts: &[i64], level: usize) -> Result<Vec<u8>, String> {
    if let [first, second, ..] = ts {
        let step = second.wrapping_sub(*first);
        if ts
            .windows(2)
            .all(|pair| pair[1].wrapping_sub(pair[0]) == step)
        {
            let mut out = Vec::with_capacity(17);
            out.push(TS_REGULAR);
            out.extend_from_slice(&first.to_le_bytes());
            out.extend_from_slice(&step.to_le_bytes());
            return Ok(out);
        }
    }
    let mut out = vec![TS_PCO];
    out.extend_from_slice(&pco_bytes(ts, level)?);
    Ok(out)
}

pub fn decode_timestamps(bytes: &[u8], n: usize, out: &mut Vec<i64>) -> Result<(), String> {
    match bytes.split_first() {
        Some((&TS_REGULAR, rest)) => {
            if rest.len() != 16 {
                return Err(format!(
                    "regular timestamps hold {} bytes, not 16",
                    rest.len()
                ));
            }
            let first = i64::from_le_bytes(rest[..8].try_into().unwrap());
            let step = i64::from_le_bytes(rest[8..].try_into().unwrap());
            out.clear();
            out.reserve(n);
            let mut ts = first;
            for _ in 0..n {
                out.push(ts);
                ts = ts.wrapping_add(step);
            }
            Ok(())
        }
        Some((&TS_PCO, rest)) => {
            timeless_codec::pco_decompress_capped_into(rest, n, "chunk timestamps", out)
        }
        Some((form, _)) => Err(format!("unknown chunk timestamp form {form}")),
        None => Err("empty chunk timestamps".into()),
    }
}

/// The values as integers times `10^k`, if every one is exactly such a
/// decimal: `decode(encode(v))` reproduces each value's bits.
fn as_decimals(values: &[f64], k: u32) -> Option<Vec<i64>> {
    let scale = 10f64.powi(k as i32);
    let mut out = Vec::with_capacity(values.len());
    for &value in values {
        let scaled = (value * scale).round();
        // NaN fails this test too: it is not a decimal.
        if scaled.is_nan() || scaled.abs() > EXACT_INT {
            return None;
        }
        let int = scaled as i64;
        if (int as f64 / scale).to_bits() != value.to_bits() {
            return None;
        }
        out.push(int);
    }
    Some(out)
}

pub fn encode_values(values: &[f64], level: usize) -> Result<Vec<u8>, String> {
    let floats = pco_bytes(values, level)?;
    let decimals = (0..=MAX_DECIMALS).find_map(|k| as_decimals(values, k).map(|ints| (k, ints)));
    if let Some((k, ints)) = decimals {
        let ints = pco_bytes(&ints, level)?;
        if ints.len() < floats.len() {
            let mut out = Vec::with_capacity(1 + ints.len());
            out.push(VAL_DECIMAL + k as u8);
            out.extend_from_slice(&ints);
            return Ok(out);
        }
    }
    let mut out = Vec::with_capacity(1 + floats.len());
    out.push(VAL_PCO);
    out.extend_from_slice(&floats);
    Ok(out)
}

pub fn decode_values(
    bytes: &[u8],
    n: usize,
    ints: &mut Vec<i64>,
    out: &mut Vec<f64>,
) -> Result<(), String> {
    match bytes.split_first() {
        Some((&VAL_PCO, rest)) => {
            timeless_codec::pco_decompress_capped_into(rest, n, "chunk values", out)
        }
        Some((&form, rest)) if (VAL_DECIMAL..=VAL_DECIMAL + MAX_DECIMALS as u8).contains(&form) => {
            timeless_codec::pco_decompress_capped_into(rest, n, "chunk values", ints)?;
            let scale = 10f64.powi(i32::from(form - VAL_DECIMAL));
            out.clear();
            out.extend(ints.iter().map(|&int| int as f64 / scale));
            Ok(())
        }
        Some((form, _)) => Err(format!("unknown chunk value form {form}")),
        None => Err("empty chunk values".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(ts: &[i64], values: &[f64]) -> (u8, u8) {
        let ts_bytes = encode_timestamps(ts, 8).unwrap();
        let val_bytes = encode_values(values, 8).unwrap();
        let (mut ts_out, mut ints, mut val_out) = (Vec::new(), Vec::new(), Vec::new());
        decode_timestamps(&ts_bytes, ts.len(), &mut ts_out).unwrap();
        decode_values(&val_bytes, values.len(), &mut ints, &mut val_out).unwrap();
        assert_eq!(ts_out, ts);
        let bits = |v: &[f64]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        assert_eq!(bits(&val_out), bits(values));
        (ts_bytes[0], val_bytes[0])
    }

    #[test]
    fn forms_are_chosen_and_round_trip_bit_exact() {
        let regular: Vec<i64> = (0..500).map(|i| 1_700_000_000_000 + i * 15_000).collect();
        let jitter: Vec<i64> = (0..500)
            .map(|i| 1_700_000_000_000 + i * 15_000 + (i % 7))
            .collect();
        let counter: Vec<f64> = (0..500).map(|i| (i * i) as f64).collect();
        let tenths: Vec<f64> = (0..500).map(|i| ((i * 37) % 1000) as f64 / 10.0).collect();
        let noise: Vec<f64> = (0..500).map(|i| (i as f64 * 0.731).sin()).collect();
        // Whole numbers already compress well as pco floats; either form
        // is fine as long as it round-trips.
        assert_eq!(round_trip(&regular, &counter).0, TS_REGULAR);
        assert_eq!(round_trip(&jitter, &tenths), (TS_PCO, VAL_DECIMAL + 1));
        assert_eq!(round_trip(&regular, &noise).1, VAL_PCO);
        // Values a decimal form cannot reproduce bit for bit stay floats.
        let special = [0.0, -0.0, f64::NAN, f64::INFINITY, 1e300, 5e-324, 0.1 + 0.2];
        let (_, form) = round_trip(&regular[..special.len()], &special);
        assert_eq!(form, VAL_PCO);
        assert_eq!(round_trip(&[42], &[1.5]).0, TS_PCO);
        round_trip(&[i64::MIN, i64::MAX], &[-2.5, 2.5]);
    }

    #[test]
    fn corrupt_forms_are_errors() {
        let (mut ts, mut ints, mut vals) = (Vec::new(), Vec::new(), Vec::new());
        assert!(decode_timestamps(&[], 1, &mut ts).is_err());
        assert!(decode_timestamps(&[9, 0], 1, &mut ts).is_err());
        assert!(decode_timestamps(&[TS_REGULAR, 1, 2], 1, &mut ts).is_err());
        assert!(decode_values(&[], 1, &mut ints, &mut vals).is_err());
        assert!(decode_values(&[200], 1, &mut ints, &mut vals).is_err());
        let good = encode_values(&[1.0, 2.0, 3.0], 8).unwrap();
        assert!(decode_values(&good, 4, &mut ints, &mut vals).is_err());
    }
}
