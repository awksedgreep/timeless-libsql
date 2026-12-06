//! Raw-chunk payload forms of `ENC_PCO_V2`.
//!
//! Each column starts with a form byte:
//!
//! - timestamps: [`TS_REGULAR`] then the first timestamp and the step,
//!   8 bytes each, when every step is the same (scrapes on a fixed
//!   interval); [`TS_STEP_EXCEPTIONS`] when almost every step is the same:
//!   the first timestamp, the common step, then the steps that differ
//!   (a missed scrape, a restart, a scrape that crossed a second boundary)
//!   as varint pairs; [`TS_PCO`] then the pco stream otherwise.
//! - values: [`VAL_PCO`] then a pco f64 stream; or `VAL_DECIMAL + k`
//!   then a pco i64 stream of the values times `10^k`, used only when
//!   every value is exactly `n / 10^k` (bit for bit, checked with the
//!   decode expression) and the integer stream is smaller. Counters and
//!   gauges reported with a few decimals compress better as integers.

pub const TS_REGULAR: u8 = 0;
pub const TS_PCO: u8 = 1;
/// `[first i64][step i64][count varint]` then `count` pairs of
/// (position gap varint, step - common step as zigzag varint).
pub const TS_STEP_EXCEPTIONS: u8 = 2;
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

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes
            .get(*pos)
            .ok_or("chunk timestamp exceptions end inside a varint")?;
        *pos += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err("chunk timestamp exception varint is too long".into())
}

/// The most common step between neighbours (the smallest on a tie).
fn common_step(ts: &[i64]) -> i64 {
    let mut steps: Vec<i64> = ts.windows(2).map(|p| p[1].wrapping_sub(p[0])).collect();
    steps.sort_unstable();
    let (mut best, mut best_run) = (steps[0], 0);
    for run in steps.chunk_by(|a, b| a == b) {
        if run.len() > best_run {
            (best, best_run) = (run[0], run.len());
        }
    }
    best
}

/// At or under one byte per this many points, the exception form is kept
/// without trying pco. pco can be a little smaller on such timestamps, but
/// the exception form skips pco on both write and read.
const EXCEPTIONS_SKIP_PCO_PER_POINT: usize = 16;

pub fn encode_timestamps(ts: &[i64], level: usize) -> Result<Vec<u8>, String> {
    if let [first, _, ..] = ts {
        let step = common_step(ts);
        let mut exceptions = Vec::new();
        let mut count = 0u64;
        let mut last = 0usize;
        for (i, pair) in ts.windows(2).enumerate() {
            let delta = pair[1].wrapping_sub(pair[0]);
            if delta != step {
                push_varint(&mut exceptions, (i - last) as u64);
                let diff = delta.wrapping_sub(step);
                push_varint(&mut exceptions, ((diff << 1) ^ (diff >> 63)) as u64);
                last = i;
                count += 1;
            }
        }
        let head = |form: u8| {
            let mut out = Vec::with_capacity(17 + exceptions.len() + 2);
            out.push(form);
            out.extend_from_slice(&first.to_le_bytes());
            out.extend_from_slice(&step.to_le_bytes());
            out
        };
        if exceptions.is_empty() {
            return Ok(head(TS_REGULAR));
        }
        let mut out = head(TS_STEP_EXCEPTIONS);
        push_varint(&mut out, count);
        out.extend_from_slice(&exceptions);
        if out.len() * EXCEPTIONS_SKIP_PCO_PER_POINT <= ts.len() {
            return Ok(out);
        }
        let pco = pco_bytes(ts, level)?;
        if out.len() <= pco.len() {
            return Ok(out);
        }
        let mut with_form = Vec::with_capacity(1 + pco.len());
        with_form.push(TS_PCO);
        with_form.extend_from_slice(&pco);
        return Ok(with_form);
    }
    let mut out = vec![TS_PCO];
    out.extend_from_slice(&pco_bytes(ts, level)?);
    Ok(out)
}

fn decode_step_exceptions(rest: &[u8], n: usize, out: &mut Vec<i64>) -> Result<(), String> {
    if rest.len() < 16 {
        return Err(format!(
            "step-exception timestamps hold {} bytes, under 16",
            rest.len()
        ));
    }
    let first = i64::from_le_bytes(rest[..8].try_into().unwrap());
    let step = i64::from_le_bytes(rest[8..16].try_into().unwrap());
    let mut pos = 16;
    let count = read_varint(rest, &mut pos)?;
    // Steps sit at positions 0..n-1; each exception names a distinct one.
    if n < 2 || count >= n as u64 {
        return Err(format!(
            "{count} timestamp exceptions in a chunk of {n} points"
        ));
    }
    out.clear();
    out.reserve(n);
    out.push(first);
    let mut ts = first;
    let mut done = 0usize; // steps applied so far
    for k in 0..count {
        let gap = read_varint(rest, &mut pos)?;
        let zigzag = read_varint(rest, &mut pos)?;
        let diff = ((zigzag >> 1) as i64) ^ -((zigzag & 1) as i64);
        // The first gap counts from step 0; later gaps from the previous
        // exception, so they are at least 1.
        let at = if k == 0 {
            Some(gap)
        } else if gap == 0 {
            None
        } else {
            (done as u64 - 1).checked_add(gap)
        }
        .filter(|&at| at < n as u64 - 1)
        .ok_or("timestamp exception positions are out of order or past the chunk")?
            as usize;
        for _ in done..at {
            ts = ts.wrapping_add(step);
            out.push(ts);
        }
        ts = ts.wrapping_add(step.wrapping_add(diff));
        out.push(ts);
        done = at + 1;
    }
    for _ in done..n - 1 {
        ts = ts.wrapping_add(step);
        out.push(ts);
    }
    if pos != rest.len() {
        return Err("chunk timestamp exceptions carry trailing bytes".into());
    }
    Ok(())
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
        Some((&TS_STEP_EXCEPTIONS, rest)) => decode_step_exceptions(rest, n, out),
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
        // Millisecond jitter that never repeats a step pattern.
        let jitter: Vec<i64> = (0..500)
            .map(|i| 1_700_000_000_000 + i * 15_000 + (i * i * 7_919) % 1_000)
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
        // Mostly regular, but for a few odd steps.
        let mut gaps = regular.clone();
        gaps.remove(100); // a missed scrape
        for t in &mut gaps[300..] {
            *t += 7_000; // a restart moved the scrape offset
        }
        gaps[0] -= 1; // the first step is odd
        let n = gaps.len();
        gaps[n - 1] += 1; // and so is the last
        assert_eq!(round_trip(&gaps, &tenths[..n]).0, TS_STEP_EXCEPTIONS);
        let seconds: Vec<i64> = (0..2048)
            .map(|i| 1_700_000_000 + i * 15 + i64::from(i % 97 == 5))
            .collect();
        let bytes = encode_timestamps(&seconds, 8).unwrap();
        assert_eq!(bytes[0], TS_STEP_EXCEPTIONS);
        // Kept without trying pco: decoding it skips pco entirely.
        assert!(bytes.len() * EXCEPTIONS_SKIP_PCO_PER_POINT <= seconds.len());
        // Steps that differ everywhere are pco's job.
        assert_eq!(round_trip(&jitter, &tenths).0, TS_PCO);
        // Wrapping steps at the ends of the range.
        round_trip(&[i64::MAX - 1, i64::MAX, i64::MIN, i64::MIN + 5], &[1.0; 4]);
        round_trip(&[i64::MIN, i64::MAX], &[-2.5, 2.5]);
    }

    #[test]
    fn step_exceptions_round_trip_any_perturbation() {
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..500 {
            let n = 2 + (next() % 300) as usize;
            let step = (next() % 60) as i64;
            let mut ts: Vec<i64> = (0..n as i64).map(|i| 1_700_000_000 + i * step).collect();
            for _ in 0..next() % 6 {
                let at = (next() % n as u64) as usize;
                let shift = (next() % 5) as i64 - 2;
                for t in &mut ts[at..] {
                    *t += shift;
                }
            }
            let bytes = encode_timestamps(&ts, 4).unwrap();
            let mut out = Vec::new();
            decode_timestamps(&bytes, n, &mut out).unwrap();
            assert_eq!(out, ts);
        }
    }

    #[test]
    fn corrupt_forms_are_errors() {
        let (mut ts, mut ints, mut vals) = (Vec::new(), Vec::new(), Vec::new());
        assert!(decode_timestamps(&[], 1, &mut ts).is_err());
        assert!(decode_timestamps(&[9, 0], 1, &mut ts).is_err());
        assert!(decode_timestamps(&[TS_REGULAR, 1, 2], 1, &mut ts).is_err());
        let exceptions = |tail: &[u8]| {
            let mut bytes = vec![TS_STEP_EXCEPTIONS];
            bytes.extend_from_slice(&100i64.to_le_bytes());
            bytes.extend_from_slice(&10i64.to_le_bytes());
            bytes.extend_from_slice(tail);
            bytes
        };
        let mut ok = Vec::new();
        decode_timestamps(&exceptions(&[1, 3, 1]), 5, &mut ok).unwrap();
        assert_eq!(ok, [100, 110, 120, 130, 139]);
        for (tail, n) in [
            (&[1, 1, 2][..], 1),                   // a single point has no steps
            (&[4, 0, 2, 0, 2, 1, 2, 2, 2][..], 4), // more exceptions than steps
            (&[2, 0, 2, 0, 2][..], 5),             // a repeated position
            (&[1, 4, 2][..], 5),                   // past the last step
            (&[1, 1, 2, 9][..], 5),                // trailing bytes
            (&[1, 1, 0x80][..], 5),                // a truncated varint
            (&[0x80; 12][..], 5),                  // an overlong varint
            (&[][..], 5),                          // no count
        ] {
            assert!(
                decode_timestamps(&exceptions(tail), n, &mut ts).is_err(),
                "{tail:?}"
            );
        }
        assert!(decode_values(&[], 1, &mut ints, &mut vals).is_err());
        assert!(decode_values(&[200], 1, &mut ints, &mut vals).is_err());
        let good = encode_values(&[1.0, 2.0, 3.0], 8).unwrap();
        assert!(decode_values(&good, 4, &mut ints, &mut vals).is_err());
    }
}
