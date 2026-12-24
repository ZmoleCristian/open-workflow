use crate::error::WorkflowError;
use crate::model::DurationParts;
use chrono::{DateTime, Utc};
use croner::Cron;
use std::time::Duration;

pub fn duration_from_parts(parts: &DurationParts) -> Result<Duration, WorkflowError> {
    let mut total_ms: u128 = 0;
    for d in parts.days.iter() {
        total_ms = add_ms(total_ms, u128::from(*d), 86_400_000)?;
    }
    for h in parts.hours.iter() {
        total_ms = add_ms(total_ms, u128::from(*h), 3_600_000)?;
    }
    for m in parts.minutes.iter() {
        total_ms = add_ms(total_ms, u128::from(*m), 60_000)?;
    }
    for s in parts.seconds.iter() {
        total_ms = add_ms(total_ms, u128::from(*s), 1_000)?;
    }
    for ms in parts.milliseconds.iter() {
        total_ms = add_ms(total_ms, u128::from(*ms), 1)?;
    }
    let ms_u64 = match u64::try_from(total_ms) {
        Ok(val) => val,
        Err(err) => {
            return Err(WorkflowError::configuration(format!(
                "duration overflow: {err}"
            )));
        }
    };
    Ok(Duration::from_millis(ms_u64))
}

pub fn parse_iso8601_duration(raw: &str) -> Result<Duration, WorkflowError> {
    let Some(rest) = raw.strip_prefix('P') else {
        return Err(WorkflowError::configuration(format!(
            "invalid ISO 8601 duration '{raw}'"
        )));
    };
    if rest.is_empty() || rest == "T" {
        return Err(WorkflowError::configuration(format!(
            "empty ISO 8601 duration '{raw}'"
        )));
    }
    let mut in_time = false;
    let mut num_buf = String::new();
    let mut total_ns: u128 = 0;
    for ch in rest.chars() {
        if ch == 'T' {
            if !num_buf.is_empty() || in_time {
                return Err(WorkflowError::configuration(format!(
                    "malformed ISO 8601 duration '{raw}'"
                )));
            }
            in_time = true;
            continue;
        }
        if ch.is_ascii_digit() || ch == '.' {
            num_buf.push(ch);
            continue;
        }
        if num_buf.is_empty() {
            return Err(WorkflowError::configuration(format!(
                "missing number before '{ch}' in '{raw}'"
            )));
        }
        let factor_ns = unit_nanos(ch, in_time, raw)?;
        let part_ns = parse_decimal_scaled(&num_buf, factor_ns, raw)?;
        total_ns = total_ns
            .checked_add(part_ns)
            .ok_or_else(|| WorkflowError::configuration("duration nanosecond overflow"))?;
        num_buf.clear();
    }
    if !num_buf.is_empty() {
        return Err(WorkflowError::configuration(format!(
            "trailing number in ISO 8601 duration '{raw}'"
        )));
    }
    let secs = total_ns / 1_000_000_000;
    let nanos = total_ns % 1_000_000_000;
    let secs_u64 = u64::try_from(secs)
        .map_err(|err| WorkflowError::configuration(format!("duration seconds overflow: {err}")))?;
    let nanos_u32 = u32::try_from(nanos)
        .map_err(|err| WorkflowError::configuration(format!("duration nanos overflow: {err}")))?;
    Ok(Duration::new(secs_u64, nanos_u32))
}

fn unit_nanos(unit: char, in_time: bool, raw: &str) -> Result<u128, WorkflowError> {
    match (in_time, unit) {
        (false, 'Y') => Ok(31_536_000_000_000_000),
        (false, 'M') => Ok(2_592_000_000_000_000),
        (false, 'W') => Ok(604_800_000_000_000),
        (false, 'D') => Ok(86_400_000_000_000),
        (true, 'H') => Ok(3_600_000_000_000),
        (true, 'M') => Ok(60_000_000_000),
        (true, 'S') => Ok(1_000_000_000),
        _ => Err(WorkflowError::configuration(format!(
            "invalid ISO 8601 unit '{unit}' in '{raw}'"
        ))),
    }
}

fn parse_decimal_scaled(num: &str, factor: u128, raw: &str) -> Result<u128, WorkflowError> {
    let segments: Vec<&str> = num.split('.').collect();
    match segments.as_slice() {
        [whole_str] => {
            let whole: u128 = whole_str.parse().map_err(|err| {
                WorkflowError::configuration(format!("invalid integer in '{raw}': {err}"))
            })?;
            whole
                .checked_mul(factor)
                .ok_or_else(|| WorkflowError::configuration("duration overflow"))
        }
        [whole_str, frac_str] => {
            let whole: u128 = whole_str.parse().map_err(|err| {
                WorkflowError::configuration(format!("invalid integer in '{raw}': {err}"))
            })?;
            let base = whole
                .checked_mul(factor)
                .ok_or_else(|| WorkflowError::configuration("duration overflow"))?;
            let frac: u128 = frac_str.parse().map_err(|err| {
                WorkflowError::configuration(format!("invalid fraction in '{raw}': {err}"))
            })?;
            let digits = u32::try_from(frac_str.len())
                .map_err(|err| WorkflowError::configuration(format!("fraction too long: {err}")))?;
            let denom = 10_u128
                .checked_pow(digits)
                .ok_or_else(|| WorkflowError::configuration("fraction precision overflow"))?;
            let scaled = frac
                .checked_mul(factor)
                .ok_or_else(|| WorkflowError::configuration("fraction multiply overflow"))?
                / denom;
            base.checked_add(scaled)
                .ok_or_else(|| WorkflowError::configuration("duration overflow"))
        }
        _ => Err(WorkflowError::configuration(format!(
            "multiple decimal points in '{raw}'"
        ))),
    }
}

fn add_ms(base: u128, count: u128, multiplier: u128) -> Result<u128, WorkflowError> {
    let delta = count
        .checked_mul(multiplier)
        .ok_or_else(|| WorkflowError::configuration("duration multiply overflow"))?;
    base.checked_add(delta)
        .ok_or_else(|| WorkflowError::configuration("duration add overflow"))
}

pub fn next_cron_occurrence(
    expression: &str,
    from: DateTime<Utc>,
) -> Result<DateTime<Utc>, WorkflowError> {
    let cron: Cron = expression.parse().map_err(|err| {
        WorkflowError::configuration(format!("invalid cron expression '{expression}': {err}"))
    })?;
    cron.find_next_occurrence(&from, false).map_err(|err| {
        WorkflowError::configuration(format!(
            "failed to compute next cron trigger for '{expression}': {err}"
        ))
    })
}
