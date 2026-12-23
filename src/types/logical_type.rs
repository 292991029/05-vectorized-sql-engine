use crate::error::{EngineError, Result};
use std::fmt;

/// Maximum logical row count per vectorized batch.
/// 2048 * 8 bytes = 16 KB, fitting comfortably inside a typical L1d cache.
pub const VECTOR_SIZE: usize = 2048;

/// Engine logical types (Scheme A: DuckDB-style self-built columnar model).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum LogicalType {
    Boolean,
    Int32,
    Int64,
    Float64,
    /// Fixed-point decimal stored as scaled `i64`. Supports precision <= 18.
    Decimal64 { precision: u8, scale: u8 },
    /// High-precision fixed-point decimal stored as scaled `i128` (used for overflow-proof SUM/products).
    Decimal128 { precision: u8, scale: u8 },
    /// Signed days since 1970-01-01 stored as `i32`.
    Date32,
    /// Calendar-aware interval (`months: i32`, `days: i32`).
    Interval,
    /// UTF-8 variable-length string.
    Utf8,
    /// Untyped SQL NULL literal, resolved against peer type during binding.
    Null,
}

impl LogicalType {
    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            LogicalType::Int32
                | LogicalType::Int64
                | LogicalType::Float64
                | LogicalType::Decimal64 { .. }
                | LogicalType::Decimal128 { .. }
        )
    }

    pub fn is_right_aligned(&self) -> bool {
        self.is_numeric()
    }

    /// Computes the implicit common supertype following the hierarchy:
    /// `Null < Int32 < Int64 < Decimal64 < Float64`.
    pub fn common_supertype(&self, other: &LogicalType) -> Result<LogicalType> {
        use LogicalType::*;

        if self == other {
            return Ok(self.clone());
        }

        match (self, other) {
            (Null, t) | (t, Null) => Ok(t.clone()),

            (Int32, Int64) | (Int64, Int32) => Ok(Int64),
            (Int32, Float64) | (Float64, Int32) => Ok(Float64),
            (Int64, Float64) | (Float64, Int64) => Ok(Float64),

            (Decimal64 { precision, scale }, Int32) | (Int32, Decimal64 { precision, scale }) => {
                let p = (*precision).max(10 + *scale).min(18);
                Ok(Decimal64 {
                    precision: p,
                    scale: *scale,
                })
            }
            (Decimal64 { precision, scale }, Int64) | (Int64, Decimal64 { precision, scale }) => {
                let p = (*precision).max(18).min(18);
                Ok(Decimal64 {
                    precision: p,
                    scale: *scale,
                })
            }
            (
                Decimal64 {
                    precision: p1,
                    scale: s1,
                },
                Decimal64 {
                    precision: p2,
                    scale: s2,
                },
            ) => {
                let s = (*s1).max(*s2);
                let int1 = p1.saturating_sub(*s1);
                let int2 = p2.saturating_sub(*s2);
                let p = int1.max(int2).saturating_add(s).min(18);
                Ok(Decimal64 {
                    precision: p,
                    scale: s,
                })
            }
            (Decimal64 { .. }, Float64) | (Float64, Decimal64 { .. }) => Ok(Float64),
            (Decimal128 { precision, scale }, Int32) | (Int32, Decimal128 { precision, scale }) => {
                let p = (*precision).max(10 + *scale).min(38);
                Ok(Decimal128 {
                    precision: p,
                    scale: *scale,
                })
            }
            (Decimal128 { precision, scale }, Int64) | (Int64, Decimal128 { precision, scale }) => {
                let p = (*precision).max(19 + *scale).min(38);
                Ok(Decimal128 {
                    precision: p,
                    scale: *scale,
                })
            }
            (
                Decimal128 {
                    precision: p1,
                    scale: s1,
                },
                Decimal64 {
                    precision: p2,
                    scale: s2,
                },
            )
            | (
                Decimal64 {
                    precision: p2,
                    scale: s2,
                },
                Decimal128 {
                    precision: p1,
                    scale: s1,
                },
            )
            | (
                Decimal128 {
                    precision: p1,
                    scale: s1,
                },
                Decimal128 {
                    precision: p2,
                    scale: s2,
                },
            ) => {
                let s = (*s1).max(*s2);
                let int1 = p1.saturating_sub(*s1);
                let int2 = p2.saturating_sub(*s2);
                let p = int1.max(int2).saturating_add(s).min(38);
                Ok(Decimal128 {
                    precision: p,
                    scale: s,
                })
            }
            (Decimal128 { .. }, Float64) | (Float64, Decimal128 { .. }) => Ok(Float64),

            _ => Err(EngineError::TypeError(format!(
                "no common supertype between {self} and {other}"
            ))),
        }
    }
}

impl fmt::Display for LogicalType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogicalType::Boolean => write!(f, "BOOLEAN"),
            LogicalType::Int32 => write!(f, "INT32"),
            LogicalType::Int64 => write!(f, "INT64"),
            LogicalType::Float64 => write!(f, "FLOAT64"),
            LogicalType::Decimal64 { precision, scale }
            | LogicalType::Decimal128 { precision, scale } => {
                write!(f, "DECIMAL({precision},{scale})")
            }
            LogicalType::Date32 => write!(f, "DATE"),
            LogicalType::Interval => write!(f, "INTERVAL"),
            LogicalType::Utf8 => write!(f, "VARCHAR"),
            LogicalType::Null => write!(f, "NULL"),
        }
    }
}

/// Returns 10^scale as `i128` for decimal arithmetic (supports scale 0..=38).
pub fn pow10_i128(scale: u8) -> Result<i128> {
    if scale > 38 {
        return Err(EngineError::TypeError(format!(
            "decimal scale {scale} exceeds maximum 38"
        )));
    }
    Ok(10_i128.pow(u32::from(scale)))
}

/// Parses a decimal string (e.g. `"123.45"`, `"-0.05"`, `"42"`) into `(unscaled_i64, precision, scale)`.
pub fn parse_decimal_str(s: &str) -> Result<(i64, u8, u8)> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(EngineError::TypeError("empty decimal literal".to_string()));
    }
    let (negative, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r)
    } else {
        (false, trimmed)
    };

    if rest.is_empty() {
        return Err(EngineError::TypeError(format!(
            "invalid decimal literal '{s}'"
        )));
    }

    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => {
            if f.contains('.') {
                return Err(EngineError::TypeError(format!(
                    "invalid decimal literal '{s}'"
                )));
            }
            (i, f)
        }
        None => (rest, ""),
    };

    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(EngineError::TypeError(format!(
            "invalid decimal literal '{s}'"
        )));
    }

    let scale = u8::try_from(frac_part.len()).map_err(|_| {
        EngineError::TypeError(format!("decimal scale too large in literal '{s}'"))
    })?;
    if scale > 18 {
        return Err(EngineError::TypeError(format!(
            "decimal scale {scale} exceeds Decimal64 limit 18 in '{s}'"
        )));
    }

    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    let stripped = digits.trim_start_matches('0');
    let precision = if stripped.is_empty() {
        scale.max(1)
    } else {
        u8::try_from(stripped.len().max(usize::from(scale))).map_err(|_| {
            EngineError::TypeError(format!("decimal precision too large in literal '{s}'"))
        })?
    };
    if precision > 18 {
        return Err(EngineError::TypeError(format!(
            "decimal precision {precision} exceeds Decimal64 limit 18 in '{s}'"
        )));
    }

    let mut acc: i128 = 0;
    for b in digits.bytes() {
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(i128::from(b - b'0')))
            .ok_or_else(|| {
                EngineError::TypeError(format!("decimal overflow parsing '{s}'"))
            })?;
    }
    if negative {
        acc = -acc;
    }
    let value = i64::try_from(acc)
        .map_err(|_| EngineError::TypeError(format!("decimal overflow in Decimal64 '{s}'")))?;
    Ok((value, precision, scale))
}

/// Rescales a `Decimal64` value from `from_scale` to `to_scale` with overflow detection.
/// Downscaling uses round-half-away-from-zero.
pub fn rescale_decimal(val: i64, from_scale: u8, to_scale: u8) -> Result<i64> {
    if from_scale == to_scale {
        return Ok(val);
    }
    if to_scale > from_scale {
        let factor = pow10_i128(to_scale - from_scale)?;
        let scaled = i128::from(val).checked_mul(factor).ok_or_else(|| {
            EngineError::ExecutionError(format!(
                "decimal overflow rescaling {val} from scale {from_scale} to {to_scale}"
            ))
        })?;
        i64::try_from(scaled).map_err(|_| {
            EngineError::ExecutionError(format!(
                "decimal overflow rescaling {val} from scale {from_scale} to {to_scale}"
            ))
        })
    } else {
        let factor = pow10_i128(from_scale - to_scale)?;
        let v = i128::from(val);
        let q = v / factor;
        let r = v % factor;
        let rounded = if r.abs() * 2 >= factor {
            if v >= 0 { q + 1 } else { q - 1 }
        } else {
            q
        };
        i64::try_from(rounded).map_err(|_| {
            EngineError::ExecutionError(format!(
                "decimal overflow rescaling {val} from scale {from_scale} to {to_scale}"
            ))
        })
    }
}

/// Rescales a `Decimal128` value from `from_scale` to `to_scale` with overflow detection.
/// Downscaling uses round-half-away-from-zero.
pub fn rescale_decimal128(val: i128, from_scale: u8, to_scale: u8) -> Result<i128> {
    if from_scale == to_scale {
        return Ok(val);
    }
    if to_scale > from_scale {
        let factor = pow10_i128(to_scale - from_scale)?;
        val.checked_mul(factor).ok_or_else(|| {
            EngineError::ExecutionError(format!(
                "decimal128 overflow rescaling {val} from scale {from_scale} to {to_scale}"
            ))
        })
    } else {
        let factor = pow10_i128(from_scale - to_scale)?;
        let q = val / factor;
        let r = val % factor;
        if r.abs() * 2 >= factor {
            if val >= 0 { Ok(q + 1) } else { Ok(q - 1) }
        } else {
            Ok(q)
        }
    }
}

/// Formats a `Decimal64` value with exact fractional zero-padding.
pub fn format_decimal(val: i64, scale: u8) -> String {
    format_decimal128(i128::from(val), scale)
}

/// Formats a `Decimal128` accumulator value with exact fractional zero-padding.
pub fn format_decimal128(val: i128, scale: u8) -> String {
    if scale == 0 {
        return val.to_string();
    }
    let negative = val < 0;
    let abs = val.unsigned_abs();
    let divisor = 10_u128.pow(u32::from(scale));
    let int_part = abs / divisor;
    let frac_part = abs % divisor;
    let width = usize::from(scale);
    if negative {
        format!("-{int_part}.{frac_part:0width$}")
    } else {
        format!("{int_part}.{frac_part:0width$}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decimal_parse_and_format() {
        assert_eq!(parse_decimal_str("123.05").unwrap(), (12305, 5, 2));
        assert_eq!(parse_decimal_str("-0.05").unwrap(), (-5, 2, 2));
        assert_eq!(parse_decimal_str("0.00").unwrap(), (0, 2, 2));
        assert_eq!(parse_decimal_str("42").unwrap(), (42, 2, 0));
        assert_eq!(format_decimal(12305, 2), "123.05");
        assert_eq!(format_decimal(-5, 2), "-0.05");
        assert_eq!(format_decimal(0, 2), "0.00");
        assert_eq!(format_decimal(7, 0), "7");
        assert!(parse_decimal_str("1234567890123456789").is_err());
        assert!(parse_decimal_str("1.2.3").is_err());
    }

    #[test]
    fn test_decimal_rescale_and_overflow() {
        assert_eq!(rescale_decimal(123, 1, 3).unwrap(), 12300);
        assert_eq!(rescale_decimal(1235, 2, 1).unwrap(), 124);
        assert_eq!(rescale_decimal(-1235, 2, 1).unwrap(), -124);
        assert!(rescale_decimal(i64::MAX, 0, 2).is_err());
    }

    #[test]
    fn test_decimal128_exceeds_i64_max() {
        let big = i128::from(i64::MAX) * 100 + 12345;
        assert_eq!(format_decimal128(big, 2), "9223372036854775930.45");
        let scaled = rescale_decimal128(big, 2, 4).unwrap();
        assert_eq!(format_decimal128(scaled, 4), "9223372036854775930.4500");
        let back = rescale_decimal128(scaled, 4, 2).unwrap();
        assert_eq!(back, big);
    }

    #[test]
    fn test_common_supertype() {
        assert_eq!(
            LogicalType::Int32.common_supertype(&LogicalType::Int64).unwrap(),
            LogicalType::Int64
        );
        assert_eq!(
            LogicalType::Null.common_supertype(&LogicalType::Date32).unwrap(),
            LogicalType::Date32
        );
        assert_eq!(
            LogicalType::Decimal64 { precision: 10, scale: 2 }
                .common_supertype(&LogicalType::Decimal64 { precision: 8, scale: 4 })
                .unwrap(),
            LogicalType::Decimal64 { precision: 12, scale: 4 }
        );
        assert_eq!(
            LogicalType::Decimal64 { precision: 10, scale: 2 }
                .common_supertype(&LogicalType::Float64)
                .unwrap(),
            LogicalType::Float64
        );
        assert!(LogicalType::Utf8.common_supertype(&LogicalType::Int64).is_err());
    }
}
