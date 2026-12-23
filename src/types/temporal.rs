use crate::error::{EngineError, Result};

/// Calendar-aware SQL interval separating months (years * 12 + months) and days.
/// Crucially, `INTERVAL '1' YEAR` is `{ months: 12, days: 0 }`, NOT 365 days.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IntervalValue {
    pub months: i32,
    pub days: i32,
}

impl IntervalValue {
    pub fn from_years(years: i32) -> Result<Self> {
        let months = years
            .checked_mul(12)
            .ok_or_else(|| EngineError::TypeError(format!("year interval overflow: {years}")))?;
        Ok(Self { months, days: 0 })
    }

    pub fn from_months(months: i32) -> Self {
        Self { months, days: 0 }
    }

    pub fn from_days(days: i32) -> Self {
        Self { months: 0, days }
    }

    pub fn negated(self) -> Result<Self> {
        let months = self
            .months
            .checked_neg()
            .ok_or_else(|| EngineError::TypeError("interval month negation overflow".to_string()))?;
        let days = self
            .days
            .checked_neg()
            .ok_or_else(|| EngineError::TypeError("interval day negation overflow".to_string()))?;
        Ok(Self { months, days })
    }
}

pub fn is_leap_year(y: i32) -> bool {
    (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

pub fn days_in_month(y: i32, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(y) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's exact pure-integer civil date -> days since 1970-01-01 algorithm.
pub fn days_from_civil(y: i32, m: u32, d: u32) -> i32 {
    let y = i64::from(y) - i64::from(m <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64; // [0, 399]
    let m_u64 = u64::from(m);
    let d_u64 = u64::from(d);
    let doy = (153 * (if m_u64 > 2 { m_u64 - 3 } else { m_u64 + 9 }) + 2) / 5 + d_u64 - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    let days = era * 146097 + (doe as i64) - 719468;
    days as i32
}

/// Howard Hinnant's exact pure-integer days since 1970-01-01 -> (year, month, day) algorithm.
pub fn civil_from_days(z: i32) -> (i32, u32, u32) {
    let z = i64::from(z) + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // [0, 399]
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = y + i64::from(m <= 2);
    (year as i32, m as u32, d as u32)
}

/// Parses an ISO date string `YYYY-MM-DD` into `Date32` (days since 1970-01-01).
pub fn parse_date32(s: &str) -> Result<i32> {
    let t = s.trim();
    let bytes = t.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(EngineError::TypeError(format!(
            "invalid DATE literal '{s}', expected YYYY-MM-DD"
        )));
    }
    let y: i32 = t[0..4]
        .parse()
        .map_err(|_| EngineError::TypeError(format!("invalid year in DATE '{s}'")))?;
    let m: u32 = t[5..7]
        .parse()
        .map_err(|_| EngineError::TypeError(format!("invalid month in DATE '{s}'")))?;
    let d: u32 = t[8..10]
        .parse()
        .map_err(|_| EngineError::TypeError(format!("invalid day in DATE '{s}'")))?;

    if !(1..=12).contains(&m) {
        return Err(EngineError::TypeError(format!(
            "month {m} out of range in DATE '{s}'"
        )));
    }
    let max_d = days_in_month(y, m);
    if d < 1 || d > max_d {
        return Err(EngineError::TypeError(format!(
            "day {d} out of range for {y:04}-{m:02} in DATE '{s}'"
        )));
    }
    Ok(days_from_civil(y, m, d))
}

/// Formats `Date32` days since 1970-01-01 as `YYYY-MM-DD`.
pub fn format_date32(days: i32) -> String {
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Adds a calendar-aware `IntervalValue` to a `Date32`:
/// applies years/months first with month-end clamping (e.g., `1996-02-29 + 1 YEAR -> 1997-02-28`),
/// then adds `days`.
pub fn date32_add_interval(days: i32, iv: IntervalValue) -> Result<i32> {
    let after_months = if iv.months != 0 {
        let (y, m, d) = civil_from_days(days);
        let total_months = i64::from(y)
            .checked_mul(12)
            .and_then(|v| v.checked_add(i64::from(m - 1)))
            .and_then(|v| v.checked_add(i64::from(iv.months)))
            .ok_or_else(|| EngineError::ExecutionError("date month overflow".to_string()))?;
        let new_y = i32::try_from(total_months.div_euclid(12))
            .map_err(|_| EngineError::ExecutionError("date year overflow".to_string()))?;
        let new_m = (total_months.rem_euclid(12) + 1) as u32;
        let max_d = days_in_month(new_y, new_m);
        let new_d = d.min(max_d);
        days_from_civil(new_y, new_m, new_d)
    } else {
        days
    };

    after_months
        .checked_add(iv.days)
        .ok_or_else(|| EngineError::ExecutionError("date day overflow".to_string()))
}

/// Subtracts a calendar-aware `IntervalValue` from a `Date32`.
pub fn date32_sub_interval(days: i32, iv: IntervalValue) -> Result<i32> {
    let neg = iv.negated()?;
    date32_add_interval(days, neg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_epoch_and_leap_year_validation() {
        assert_eq!(parse_date32("1970-01-01").unwrap(), 0);
        assert_eq!(format_date32(0), "1970-01-01");
        assert_eq!(format_date32(parse_date32("1969-12-31").unwrap()), "1969-12-31");
        assert_eq!(parse_date32("1969-12-31").unwrap(), -1);
        assert!(parse_date32("1996-02-29").is_ok());
        assert!(parse_date32("2000-02-29").is_ok());
        assert!(parse_date32("1900-02-29").is_err());
        assert!(parse_date32("1999-02-29").is_err());
        assert!(parse_date32("1999-13-01").is_err());
    }

    #[test]
    fn test_tpch_date_interval_arithmetic() {
        // TPC-H Q6: DATE '1994-01-01' + INTERVAL '1' YEAR = 1995-01-01
        let d = parse_date32("1994-01-01").unwrap();
        let next = date32_add_interval(d, IntervalValue::from_years(1).unwrap()).unwrap();
        assert_eq!(format_date32(next), "1995-01-01");

        // Leap day clamping: 1996-02-29 + 1 YEAR = 1997-02-28
        let leap = parse_date32("1996-02-29").unwrap();
        let next_leap = date32_add_interval(leap, IntervalValue::from_years(1).unwrap()).unwrap();
        assert_eq!(format_date32(next_leap), "1997-02-28");

        // Leap day preserved across 4 years
        let four_years = date32_add_interval(leap, IntervalValue::from_years(4).unwrap()).unwrap();
        assert_eq!(format_date32(four_years), "2000-02-29");

        // TPC-H Q1: DATE '1998-12-01' - INTERVAL '90' DAY = 1998-09-02
        let q1 = parse_date32("1998-12-01").unwrap();
        let q1_sub = date32_sub_interval(q1, IntervalValue::from_days(90)).unwrap();
        assert_eq!(format_date32(q1_sub), "1998-09-02");
    }
}
