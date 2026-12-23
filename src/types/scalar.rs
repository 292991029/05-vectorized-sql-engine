use crate::error::{EngineError, Result};
use crate::types::logical_type::{
    LogicalType, format_decimal, format_decimal128, parse_decimal_str, pow10_i128, rescale_decimal,
    rescale_decimal128,
};
use crate::types::temporal::{IntervalValue, format_date32, parse_date32};
use std::cmp::Ordering;

/// Scalar value used for literals, constant vectors, baseline row execution, and display.
#[derive(Debug, Clone)]
pub enum ScalarValue {
    Null,
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Float64(f64),
    Decimal64 {
        value: i64,
        precision: u8,
        scale: u8,
    },
    Decimal128 {
        value: i128,
        precision: u8,
        scale: u8,
    },
    Date32(i32),
    Interval(IntervalValue),
    Utf8(String),
}

impl PartialEq for ScalarValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (ScalarValue::Null, ScalarValue::Null) => true,
            (ScalarValue::Boolean(a), ScalarValue::Boolean(b)) => a == b,
            (ScalarValue::Int32(a), ScalarValue::Int32(b)) => a == b,
            (ScalarValue::Int64(a), ScalarValue::Int64(b)) => a == b,
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                cmp_f64_sql(*a, *b) == Ordering::Equal
            }
            (
                ScalarValue::Decimal64 {
                    value: v1,
                    scale: s1,
                    ..
                },
                ScalarValue::Decimal64 {
                    value: v2,
                    scale: s2,
                    ..
                },
            ) => {
                if s1 == s2 {
                    v1 == v2
                } else {
                    let max_s = (*s1).max(*s2);
                    match (pow10_i128(max_s - s1), pow10_i128(max_s - s2)) {
                        (Ok(f1), Ok(f2)) => i128::from(*v1) * f1 == i128::from(*v2) * f2,
                        _ => false,
                    }
                }
            }
            (
                ScalarValue::Decimal128 {
                    value: v1,
                    scale: s1,
                    ..
                },
                ScalarValue::Decimal128 {
                    value: v2,
                    scale: s2,
                    ..
                },
            ) => {
                if s1 == s2 {
                    v1 == v2
                } else {
                    let max_s = (*s1).max(*s2);
                    match (
                        rescale_decimal128(*v1, *s1, max_s),
                        rescale_decimal128(*v2, *s2, max_s),
                    ) {
                        (Ok(a), Ok(b)) => a == b,
                        _ => false,
                    }
                }
            }
            (
                ScalarValue::Decimal64 {
                    value: v1,
                    scale: s1,
                    ..
                },
                ScalarValue::Decimal128 {
                    value: v2,
                    scale: s2,
                    ..
                },
            )
            | (
                ScalarValue::Decimal128 {
                    value: v2,
                    scale: s2,
                    ..
                },
                ScalarValue::Decimal64 {
                    value: v1,
                    scale: s1,
                    ..
                },
            ) => {
                let max_s = (*s1).max(*s2);
                match (
                    rescale_decimal128(i128::from(*v1), *s1, max_s),
                    rescale_decimal128(*v2, *s2, max_s),
                ) {
                    (Ok(a), Ok(b)) => a == b,
                    _ => false,
                }
            }
            (ScalarValue::Date32(a), ScalarValue::Date32(b)) => a == b,
            (ScalarValue::Interval(a), ScalarValue::Interval(b)) => a == b,
            (ScalarValue::Utf8(a), ScalarValue::Utf8(b)) => a == b,
            _ => false,
        }
    }
}

/// Total SQL ordering for `f64`: `-0.0 == 0.0`, `NaN == NaN`, and `NaN` sorts
/// greater than `+Infinity` (matching DuckDB/PostgreSQL strict weak ordering).
#[inline]
pub fn cmp_f64_sql(a: f64, b: f64) -> Ordering {
    let a = if a == 0.0 { 0.0 } else { a };
    let b = if b == 0.0 { 0.0 } else { b };
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

impl ScalarValue {
    pub fn is_null(&self) -> bool {
        matches!(self, ScalarValue::Null)
    }

    pub fn logical_type(&self) -> LogicalType {
        match self {
            ScalarValue::Null => LogicalType::Null,
            ScalarValue::Boolean(_) => LogicalType::Boolean,
            ScalarValue::Int32(_) => LogicalType::Int32,
            ScalarValue::Int64(_) => LogicalType::Int64,
            ScalarValue::Float64(_) => LogicalType::Float64,
            ScalarValue::Decimal64 {
                precision, scale, ..
            } => LogicalType::Decimal64 {
                precision: *precision,
                scale: *scale,
            },
            ScalarValue::Decimal128 {
                precision, scale, ..
            } => LogicalType::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            ScalarValue::Date32(_) => LogicalType::Date32,
            ScalarValue::Interval(_) => LogicalType::Interval,
            ScalarValue::Utf8(_) => LogicalType::Utf8,
        }
    }

    pub fn format_display(&self) -> String {
        match self {
            ScalarValue::Null => "NULL".to_string(),
            ScalarValue::Boolean(b) => b.to_string(),
            ScalarValue::Int32(v) => v.to_string(),
            ScalarValue::Int64(v) => v.to_string(),
            ScalarValue::Float64(v) => {
                if v.is_finite() {
                    format!("{v}")
                } else {
                    v.to_string()
                }
            }
            ScalarValue::Decimal64 { value, scale, .. } => format_decimal(*value, *scale),
            ScalarValue::Decimal128 { value, scale, .. } => format_decimal128(*value, *scale),
            ScalarValue::Date32(d) => format_date32(*d),
            ScalarValue::Interval(iv) => format!("{} months {} days", iv.months, iv.days),
            ScalarValue::Utf8(s) => s.clone(),
        }
    }

    pub fn cast_to(&self, target: &LogicalType) -> Result<ScalarValue> {
        if matches!(self, ScalarValue::Null) || matches!(target, LogicalType::Null) {
            return Ok(ScalarValue::Null);
        }
        if &self.logical_type() == target {
            return Ok(self.clone());
        }

        match (self, target) {
            (ScalarValue::Int32(v), LogicalType::Int64) => Ok(ScalarValue::Int64(i64::from(*v))),
            (ScalarValue::Int64(v), LogicalType::Int32) => {
                let i = i32::try_from(*v)
                    .map_err(|_| EngineError::TypeError(format!("cannot cast {v} to INT32")))?;
                Ok(ScalarValue::Int32(i))
            }
            (ScalarValue::Int32(v), LogicalType::Float64) => Ok(ScalarValue::Float64(f64::from(*v))),
            (ScalarValue::Int64(v), LogicalType::Float64) => Ok(ScalarValue::Float64(*v as f64)),
            (
                ScalarValue::Decimal64 { value, scale, .. },
                LogicalType::Float64,
            ) => {
                let div = pow10_i128(*scale)? as f64;
                Ok(ScalarValue::Float64((*value as f64) / div))
            }
            (
                ScalarValue::Int32(v),
                LogicalType::Decimal64 { precision, scale },
            ) => {
                let scaled = rescale_decimal(i64::from(*v), 0, *scale)?;
                Ok(ScalarValue::Decimal64 {
                    value: scaled,
                    precision: *precision,
                    scale: *scale,
                })
            }
            (
                ScalarValue::Int64(v),
                LogicalType::Decimal64 { precision, scale },
            ) => {
                let scaled = rescale_decimal(*v, 0, *scale)?;
                Ok(ScalarValue::Decimal64 {
                    value: scaled,
                    precision: *precision,
                    scale: *scale,
                })
            }
            (
                ScalarValue::Decimal64 { value, scale: fs, .. },
                LogicalType::Decimal64 { precision, scale: ts },
            ) => {
                let scaled = rescale_decimal(*value, *fs, *ts)?;
                Ok(ScalarValue::Decimal64 {
                    value: scaled,
                    precision: *precision,
                    scale: *ts,
                })
            }
            (
                ScalarValue::Decimal64 { value, scale, .. },
                LogicalType::Int64,
            ) => {
                let i = rescale_decimal(*value, *scale, 0)?;
                Ok(ScalarValue::Int64(i))
            }
            (
                ScalarValue::Decimal64 { value, scale: fs, .. },
                LogicalType::Decimal128 { precision, scale: ts },
            ) => {
                let scaled = rescale_decimal128(i128::from(*value), *fs, *ts)?;
                Ok(ScalarValue::Decimal128 {
                    value: scaled,
                    precision: *precision,
                    scale: *ts,
                })
            }
            (
                ScalarValue::Decimal128 { value, scale: fs, .. },
                LogicalType::Decimal128 { precision, scale: ts },
            ) => {
                let scaled = rescale_decimal128(*value, *fs, *ts)?;
                Ok(ScalarValue::Decimal128 {
                    value: scaled,
                    precision: *precision,
                    scale: *ts,
                })
            }
            (
                ScalarValue::Decimal128 { value, scale: fs, .. },
                LogicalType::Decimal64 { precision, scale: ts },
            ) => {
                let scaled = rescale_decimal128(*value, *fs, *ts)?;
                let v = i64::try_from(scaled).map_err(|_| {
                    EngineError::TypeError(format!(
                        "decimal128 value overflows DECIMAL({precision},{ts})"
                    ))
                })?;
                Ok(ScalarValue::Decimal64 {
                    value: v,
                    precision: *precision,
                    scale: *ts,
                })
            }
            (
                ScalarValue::Int32(v),
                LogicalType::Decimal128 { precision, scale },
            ) => {
                let scaled = rescale_decimal128(i128::from(*v), 0, *scale)?;
                Ok(ScalarValue::Decimal128 {
                    value: scaled,
                    precision: *precision,
                    scale: *scale,
                })
            }
            (
                ScalarValue::Int64(v),
                LogicalType::Decimal128 { precision, scale },
            ) => {
                let scaled = rescale_decimal128(i128::from(*v), 0, *scale)?;
                Ok(ScalarValue::Decimal128 {
                    value: scaled,
                    precision: *precision,
                    scale: *scale,
                })
            }
            (
                ScalarValue::Decimal128 { value, scale, .. },
                LogicalType::Float64,
            ) => {
                let div = pow10_i128(*scale)? as f64;
                Ok(ScalarValue::Float64((*value as f64) / div))
            }
            (
                ScalarValue::Decimal128 { value, scale, .. },
                LogicalType::Int64,
            ) => {
                let scaled = rescale_decimal128(*value, *scale, 0)?;
                let i = i64::try_from(scaled).map_err(|_| {
                    EngineError::TypeError("decimal128 overflows INT64".to_string())
                })?;
                Ok(ScalarValue::Int64(i))
            }
            (ScalarValue::Float64(v), LogicalType::Int64) => Ok(ScalarValue::Int64(*v as i64)),
            (ScalarValue::Float64(v), LogicalType::Int32) => Ok(ScalarValue::Int32(*v as i32)),
            (
                ScalarValue::Float64(v),
                LogicalType::Decimal64 { precision, scale },
            ) => {
                if !v.is_finite() {
                    return Err(EngineError::TypeError(format!(
                        "cannot cast {v} to DECIMAL({precision},{scale})"
                    )));
                }
                let factor = pow10_i128(*scale)? as f64;
                let scaled = (*v * factor).round();
                if !scaled.is_finite() || scaled < (i64::MIN as f64) || scaled > (i64::MAX as f64)
                {
                    return Err(EngineError::TypeError(format!(
                        "cannot cast {v} to DECIMAL({precision},{scale})"
                    )));
                }
                let value = i64::try_from(scaled as i128).map_err(|_| {
                    EngineError::TypeError(format!(
                        "cannot cast {v} to DECIMAL({precision},{scale})"
                    ))
                })?;
                Ok(ScalarValue::Decimal64 {
                    value,
                    precision: *precision,
                    scale: *scale,
                })
            }
            (
                ScalarValue::Float64(v),
                LogicalType::Decimal128 { precision, scale },
            ) => {
                if !v.is_finite() {
                    return Err(EngineError::TypeError(format!(
                        "cannot cast {v} to DECIMAL({precision},{scale})"
                    )));
                }
                let factor = pow10_i128(*scale)? as f64;
                let scaled = (*v * factor).round();
                let limit = pow10_i128(*precision)?;
                if !scaled.is_finite() || scaled.abs() >= (limit as f64) {
                    return Err(EngineError::TypeError(format!(
                        "cannot cast {v} to DECIMAL({precision},{scale})"
                    )));
                }
                let value = scaled as i128;
                if value >= limit || value <= -limit {
                    return Err(EngineError::TypeError(format!(
                        "cannot cast {v} to DECIMAL({precision},{scale})"
                    )));
                }
                Ok(ScalarValue::Decimal128 {
                    value,
                    precision: *precision,
                    scale: *scale,
                })
            }
            (ScalarValue::Utf8(s), LogicalType::Int32) => {
                let v = s
                    .trim()
                    .parse::<i32>()
                    .map_err(|_| EngineError::TypeError(format!("cannot cast '{s}' to INT32")))?;
                Ok(ScalarValue::Int32(v))
            }
            (ScalarValue::Utf8(s), LogicalType::Int64) => {
                let v = s
                    .trim()
                    .parse::<i64>()
                    .map_err(|_| EngineError::TypeError(format!("cannot cast '{s}' to INT64")))?;
                Ok(ScalarValue::Int64(v))
            }
            (ScalarValue::Utf8(s), LogicalType::Float64) => {
                let v = s
                    .trim()
                    .parse::<f64>()
                    .map_err(|_| EngineError::TypeError(format!("cannot cast '{s}' to FLOAT64")))?;
                Ok(ScalarValue::Float64(v))
            }
            (ScalarValue::Utf8(s), LogicalType::Date32) => Ok(ScalarValue::Date32(parse_date32(s)?)),
            (
                ScalarValue::Utf8(s),
                LogicalType::Decimal64 { precision, scale },
            ) => {
                let (v, _, fs) = parse_decimal_str(s)?;
                let scaled = rescale_decimal(v, fs, *scale)?;
                Ok(ScalarValue::Decimal64 {
                    value: scaled,
                    precision: *precision,
                    scale: *scale,
                })
            }
            (
                ScalarValue::Utf8(s),
                LogicalType::Decimal128 { precision, scale },
            ) => {
                let (v, _, fs) = parse_decimal_str(s)?;
                let scaled = rescale_decimal128(i128::from(v), fs, *scale)?;
                Ok(ScalarValue::Decimal128 {
                    value: scaled,
                    precision: *precision,
                    scale: *scale,
                })
            }
            (ScalarValue::Utf8(s), LogicalType::Boolean) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "t" | "yes" => Ok(ScalarValue::Boolean(true)),
                "false" | "0" | "f" | "no" => Ok(ScalarValue::Boolean(false)),
                _ => Err(EngineError::TypeError(format!(
                    "cannot cast '{s}' to BOOLEAN"
                ))),
            },
            (other, LogicalType::Utf8) => Ok(ScalarValue::Utf8(other.format_display())),
            _ => Err(EngineError::TypeError(format!(
                "cannot cast {} to {target}",
                self.logical_type()
            ))),
        }
    }

    /// Total SQL ordering for sorting / ranking / TopN (treats `NaN == NaN` and `NaN > +Inf`).
    pub fn total_cmp_values(&self, other: &Self) -> Result<Ordering> {
        match (self, other) {
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => Ok(cmp_f64_sql(*a, *b)),
            _ => Ok(self.partial_cmp_values(other)?.unwrap_or(Ordering::Equal)),
        }
    }

    /// Compares two non-null scalar values (returning `Ok(None)` if either is `Null`).
    pub fn partial_cmp_values(&self, other: &Self) -> Result<Option<Ordering>> {
        if self.is_null() || other.is_null() {
            return Ok(None);
        }
        match (self, other) {
            (ScalarValue::Boolean(a), ScalarValue::Boolean(b)) => Ok(a.partial_cmp(b)),
            (ScalarValue::Int32(a), ScalarValue::Int32(b)) => Ok(a.partial_cmp(b)),
            (ScalarValue::Int64(a), ScalarValue::Int64(b)) => Ok(a.partial_cmp(b)),
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => Ok(a.partial_cmp(b)),
            (ScalarValue::Date32(a), ScalarValue::Date32(b)) => Ok(a.partial_cmp(b)),
            (ScalarValue::Utf8(a), ScalarValue::Utf8(b)) => Ok(a.partial_cmp(b)),
            (
                ScalarValue::Decimal128 {
                    value: v1,
                    scale: s1,
                    ..
                },
                ScalarValue::Decimal128 {
                    value: v2,
                    scale: s2,
                    ..
                },
            ) => {
                if s1 == s2 {
                    Ok(v1.partial_cmp(v2))
                } else {
                    let max_s = (*s1).max(*s2);
                    let a = rescale_decimal128(*v1, *s1, max_s)?;
                    let b = rescale_decimal128(*v2, *s2, max_s)?;
                    Ok(a.partial_cmp(&b))
                }
            }
            (
                ScalarValue::Decimal64 {
                    value: v1,
                    scale: s1,
                    ..
                },
                ScalarValue::Decimal64 {
                    value: v2,
                    scale: s2,
                    ..
                },
            ) => {
                if s1 == s2 {
                    Ok(v1.partial_cmp(v2))
                } else {
                    let max_s = (*s1).max(*s2);
                    let f1 = pow10_i128(max_s - s1)?;
                    let f2 = pow10_i128(max_s - s2)?;
                    let a = i128::from(*v1).checked_mul(f1).ok_or_else(|| {
                        EngineError::ExecutionError("decimal compare overflow".to_string())
                    })?;
                    let b = i128::from(*v2).checked_mul(f2).ok_or_else(|| {
                        EngineError::ExecutionError("decimal compare overflow".to_string())
                    })?;
                    Ok(a.partial_cmp(&b))
                }
            }
            _ => {
                let target = self.logical_type().common_supertype(&other.logical_type())?;
                let a = self.cast_to(&target)?;
                let b = other.cast_to(&target)?;
                a.partial_cmp_values(&b)
            }
        }
    }
}
