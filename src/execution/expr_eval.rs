use crate::error::{EngineError, Result};
use crate::sql::ast::{BinaryOp, UnaryOp};
use crate::sql::binder::{BoundExpr, ScalarFunc};
use crate::types::{
    ColumnVector, DataChunk, FlatData, LogicalType, ScalarValue, SelectionVector, StringBuffer,
    ValidityMask, civil_from_days, date32_add_interval, date32_sub_interval, pow10_i128,
    rescale_decimal, rescale_decimal128,
};
use std::cmp::Ordering;

/// Evaluates a bound expression over all logical rows of `chunk`, returning a `ColumnVector`
/// aligned to `0..chunk.len()` (preserving `Constant` and zero-copy `ColumnRef` slices where possible).
pub fn eval_expr(expr: &BoundExpr, chunk: &DataChunk) -> Result<ColumnVector> {
    eval_selected(expr, chunk, chunk.selection())
}

fn eval_selected(
    expr: &BoundExpr,
    chunk: &DataChunk,
    selection: Option<&SelectionVector>,
) -> Result<ColumnVector> {
    let len = selection.map_or(chunk.len(), SelectionVector::len);
    let eval = |sub: &BoundExpr| eval_selected(sub, chunk, selection);
    match expr {
        BoundExpr::Literal(val) => Ok(ColumnVector::constant(val.clone())),
        BoundExpr::ColumnRef { index, .. } => {
            let col = chunk.columns.get(*index).ok_or_else(|| {
                EngineError::ExecutionError(format!(
                    "column index {index} out of range (chunk has {} cols)",
                    chunk.columns.len()
                ))
            })?;
            Ok(match selection {
                Some(sel) => col.slice_with_selection(sel),
                None => col.clone(),
            })
        }
        BoundExpr::UnaryOp {
            op,
            expr: inner,
            data_type,
        } => {
            let v = eval(inner)?;
            eval_unary(*op, &v, data_type, len)
        }
        BoundExpr::BinaryOp {
            left,
            op,
            right,
            data_type,
        } => {
            let lv = eval(left)?;
            let rv = eval(right)?;
            eval_binary(&lv, *op, &rv, data_type, len)
        }
        BoundExpr::IsNull {
            expr: inner,
            negated,
        } => {
            let v = eval(inner)?;
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                let is_null = v.value_at(i).is_null();
                out.push(u8::from(if *negated { !is_null } else { is_null }));
            }
            Ok(ColumnVector::flat(
                LogicalType::Boolean,
                FlatData::Bool(out),
                ValidityMask::all_valid(),
            ))
        }
        BoundExpr::InList {
            expr: inner,
            list,
            negated,
        } => {
            if list.is_empty() {
                return Ok(ColumnVector::constant(ScalarValue::Boolean(*negated)));
            }
            let x = eval(inner)?;
            let list_vals = list.iter().map(eval).collect::<Result<Vec<_>>>()?;
            let mut out = Vec::with_capacity(len);
            let mut validity = ValidityMask::all_valid();
            for row in 0..len {
                let lhs = x.value_at(row);
                if lhs.is_null() {
                    out.push(0);
                    validity.set_null(row);
                    continue;
                }
                let mut found = false;
                let mut saw_null = false;
                for lv in &list_vals {
                    let rhs = lv.value_at(row);
                    if rhs.is_null() {
                        saw_null = true;
                        continue;
                    }
                    if lhs.partial_cmp_values(&rhs)? == Some(Ordering::Equal) {
                        found = true;
                        break;
                    }
                }
                if found {
                    out.push(u8::from(!*negated));
                } else if saw_null {
                    out.push(0);
                    validity.set_null(row);
                } else {
                    out.push(u8::from(*negated));
                }
            }
            validity.compact(len);
            Ok(ColumnVector::flat(
                LogicalType::Boolean,
                FlatData::Bool(out),
                validity,
            ))
        }
        BoundExpr::Like {
            expr: inner,
            pattern,
            negated,
        } => {
            let x = eval(inner)?;
            let p = eval(pattern)?;
            let mut out = Vec::with_capacity(len);
            let mut validity = ValidityMask::all_valid();
            for row in 0..len {
                match (x.value_at(row), p.value_at(row)) {
                    (ScalarValue::Utf8(s), ScalarValue::Utf8(pat)) => {
                        let matched = sql_like_match(&s, &pat);
                        out.push(u8::from(if *negated { !matched } else { matched }));
                    }
                    (ScalarValue::Null, _) | (_, ScalarValue::Null) => {
                        out.push(0);
                        validity.set_null(row);
                    }
                    (a, b) => {
                        return Err(EngineError::TypeError(format!(
                            "LIKE requires VARCHAR operands, got {} and {}",
                            a.logical_type(),
                            b.logical_type()
                        )));
                    }
                }
            }
            validity.compact(len);
            Ok(ColumnVector::flat(
                LogicalType::Boolean,
                FlatData::Bool(out),
                validity,
            ))
        }
        BoundExpr::Cast {
            expr: inner,
            target_type,
        } => {
            let v = eval(inner)?;
            if v.logical_type() == target_type {
                return Ok(v);
            }
            if let ColumnVector::Constant { value, .. } = &v {
                return Ok(ColumnVector::constant(value.cast_to(target_type)?));
            }
            let mut scalars = Vec::with_capacity(len);
            for row in 0..len {
                scalars.push(v.value_at(row).cast_to(target_type)?);
            }
            scalars_to_vector(scalars, target_type)
        }
        BoundExpr::Case {
            when_then,
            else_expr,
            data_type,
        } => {
            // Track logical row positions for scattering results. Compose with any
            // outer WHERE/CASE selection only when accessing the physical columns.
            let eval_rows = |branch: &BoundExpr, rows: &[u32]| {
                if rows.len() == len {
                    return eval(branch);
                }
                let mut selected = SelectionVector::new(rows.to_vec());
                if let Some(outer) = selection {
                    selected = outer.compose(&selected);
                }
                eval_selected(branch, chunk, Some(&selected))
            };
            let mut scalars = vec![ScalarValue::Null; len];
            let mut write_rows = |branch: &BoundExpr, rows: &[u32]| -> Result<()> {
                if !rows.is_empty() {
                    let values = eval_rows(branch, rows)?;
                    for (i, &row) in rows.iter().enumerate() {
                        scalars[row as usize] = values.value_at(i).cast_to(data_type)?;
                    }
                }
                Ok(())
            };
            let mut pending: Vec<u32> = (0..len as u32).collect();
            for (condition, branch) in when_then {
                if pending.is_empty() {
                    break;
                }
                let mask = eval_rows(condition, &pending)?;
                let mut matched = Vec::new();
                let mut rest = Vec::new();
                for (i, row) in pending.into_iter().enumerate() {
                    if matches!(mask.value_at(i), ScalarValue::Boolean(true)) {
                        matched.push(row);
                    } else {
                        rest.push(row);
                    }
                }
                write_rows(branch, &matched)?;
                pending = rest;
            }
            if let Some(branch) = else_expr {
                write_rows(branch, &pending)?;
            }
            scalars_to_vector(scalars, data_type)
        }
        BoundExpr::ScalarFunc {
            func,
            args,
            data_type,
        } => {
            let arg_vecs: Vec<ColumnVector> = args
                .iter()
                .map(eval)
                .collect::<Result<Vec<_>>>()?;
            if arg_vecs
                .iter()
                .all(|v| matches!(v, ColumnVector::Constant { .. }))
            {
                let cargs: Vec<ScalarValue> = arg_vecs.iter().map(|v| v.value_at(0)).collect();
                return Ok(ColumnVector::constant(eval_scalar_func_scalar(
                    *func, &cargs, data_type,
                )?));
            }
            let mut row_args: Vec<ScalarValue> = Vec::with_capacity(arg_vecs.len());
            let mut out = Vec::with_capacity(len);
            for row in 0..len {
                row_args.clear();
                for av in &arg_vecs {
                    row_args.push(av.value_at(row));
                }
                out.push(eval_scalar_func_scalar(*func, &row_args, data_type)?);
            }
            scalars_to_vector(out, data_type)
        }
    }
}

/// Evaluates a scalar SQL function on row-level `ScalarValue` arguments.
pub fn eval_scalar_func_scalar(
    func: ScalarFunc,
    args: &[ScalarValue],
    out_type: &LogicalType,
) -> Result<ScalarValue> {
    match func {
        ScalarFunc::Coalesce => {
            for a in args {
                if !a.is_null() {
                    return a.cast_to(out_type);
                }
            }
            Ok(ScalarValue::Null)
        }
        ScalarFunc::Round => {
            let Some(first) = args.first() else {
                return Ok(ScalarValue::Null);
            };
            if first.is_null() {
                return Ok(ScalarValue::Null);
            }
            let digits: i64 = match args.get(1) {
                None => 0,
                Some(ScalarValue::Null) => return Ok(ScalarValue::Null),
                Some(ScalarValue::Int32(d)) => i64::from(*d),
                Some(ScalarValue::Int64(d)) => *d,
                Some(other) => {
                    return Err(EngineError::TypeError(format!(
                        "ROUND precision must be integer, got {}",
                        other.logical_type()
                    )));
                }
            };
            match first {
                ScalarValue::Decimal64 {
                    value,
                    precision,
                    scale,
                } => {
                    let r = round_decimal_i128(i128::from(*value), *scale, digits)?;
                    let v64 = i64::try_from(r).map_err(|_| {
                        EngineError::ExecutionError("ROUND decimal64 overflow".to_string())
                    })?;
                    Ok(ScalarValue::Decimal64 {
                        value: v64,
                        precision: *precision,
                        scale: *scale,
                    })
                }
                ScalarValue::Decimal128 {
                    value,
                    precision,
                    scale,
                } => {
                    let r = round_decimal_i128(*value, *scale, digits)?;
                    Ok(ScalarValue::Decimal128 {
                        value: r,
                        precision: *precision,
                        scale: *scale,
                    })
                }
                other_val => {
                    let v = match other_val {
                        ScalarValue::Float64(x) => *x,
                        ScalarValue::Int32(x) => f64::from(*x),
                        ScalarValue::Int64(x) => *x as f64,
                        other => {
                            return Err(EngineError::TypeError(format!(
                                "ROUND unsupported for {}",
                                other.logical_type()
                            )));
                        }
                    };
                    if !v.is_finite() {
                        return Ok(ScalarValue::Float64(v));
                    }
                    let res = if digits >= 0 {
                        let factor = 10_f64.powi(digits.min(300) as i32);
                        (v * factor).round() / factor
                    } else {
                        let factor = 10_f64.powi((-digits).min(300) as i32);
                        (v / factor).round() * factor
                    };
                    let res = if res == 0.0 { 0.0 } else { res };
                    Ok(ScalarValue::Float64(res))
                }
            }
        }
        ScalarFunc::Substring => {
            if args.iter().any(ScalarValue::is_null) {
                return Ok(ScalarValue::Null);
            }
            let s = match &args[0] {
                ScalarValue::Utf8(s) => s,
                other => {
                    return Err(EngineError::TypeError(format!(
                        "SUBSTRING expects VARCHAR, got {}",
                        other.logical_type()
                    )));
                }
            };
            let start: i64 = match &args[1] {
                ScalarValue::Int32(v) => i64::from(*v),
                ScalarValue::Int64(v) => *v,
                other => {
                    return Err(EngineError::TypeError(format!(
                        "SUBSTRING start must be integer, got {}",
                        other.logical_type()
                    )));
                }
            };
            let len: Option<i64> = match args.get(2) {
                None => None,
                Some(ScalarValue::Int32(v)) => Some(i64::from(*v)),
                Some(ScalarValue::Int64(v)) => Some(*v),
                Some(other) => {
                    return Err(EngineError::TypeError(format!(
                        "SUBSTRING length must be integer, got {}",
                        other.logical_type()
                    )));
                }
            };
            if let Some(l) = len
                && l <= 0
            {
                return Ok(ScalarValue::Utf8(String::new()));
            }
            let end = len.map(|l| start.saturating_add(l));
            let mut out = String::new();
            for (i, ch) in s.chars().enumerate() {
                let pos = (i as i64) + 1; // 1-based SQL index
                if pos < start {
                    continue;
                }
                if let Some(e) = end
                    && pos >= e
                {
                    break;
                }
                out.push(ch);
            }
            Ok(ScalarValue::Utf8(out))
        }
        ScalarFunc::Lower => match args.first() {
            Some(ScalarValue::Utf8(s)) => Ok(ScalarValue::Utf8(s.to_lowercase())),
            Some(ScalarValue::Null) | None => Ok(ScalarValue::Null),
            Some(other) => Err(EngineError::TypeError(format!(
                "LOWER expects VARCHAR, got {}",
                other.logical_type()
            ))),
        },
        ScalarFunc::Upper => match args.first() {
            Some(ScalarValue::Utf8(s)) => Ok(ScalarValue::Utf8(s.to_uppercase())),
            Some(ScalarValue::Null) | None => Ok(ScalarValue::Null),
            Some(other) => Err(EngineError::TypeError(format!(
                "UPPER expects VARCHAR, got {}",
                other.logical_type()
            ))),
        },
        ScalarFunc::ExtractYear | ScalarFunc::ExtractMonth | ScalarFunc::ExtractDay => {
            match args.first() {
                Some(ScalarValue::Date32(days)) => {
                    let (y, m, d) = civil_from_days(*days);
                    let val = match func {
                        ScalarFunc::ExtractYear => i64::from(y),
                        ScalarFunc::ExtractMonth => i64::from(m),
                        ScalarFunc::ExtractDay => i64::from(d),
                        _ => unreachable!(),
                    };
                    Ok(ScalarValue::Int64(val))
                }
                Some(ScalarValue::Null) | None => Ok(ScalarValue::Null),
                Some(other) => Err(EngineError::TypeError(format!(
                    "EXTRACT expects DATE, got {}",
                    other.logical_type()
                ))),
            }
        }
        ScalarFunc::Trim => match args.first() {
            Some(ScalarValue::Utf8(s)) => Ok(ScalarValue::Utf8(s.trim().to_string())),
            Some(ScalarValue::Null) | None => Ok(ScalarValue::Null),
            Some(other) => Err(EngineError::TypeError(format!(
                "TRIM expects VARCHAR, got {}",
                other.logical_type()
            ))),
        },
        ScalarFunc::Length => match args.first() {
            Some(ScalarValue::Utf8(s)) => Ok(ScalarValue::Int64(s.chars().count() as i64)),
            Some(ScalarValue::Null) | None => Ok(ScalarValue::Null),
            Some(other) => Err(EngineError::TypeError(format!(
                "LENGTH expects VARCHAR, got {}",
                other.logical_type()
            ))),
        },
        ScalarFunc::Replace => {
            if args.iter().any(ScalarValue::is_null) {
                return Ok(ScalarValue::Null);
            }
            match (&args[0], &args[1], &args[2]) {
                (ScalarValue::Utf8(s), ScalarValue::Utf8(from), ScalarValue::Utf8(to)) => {
                    Ok(ScalarValue::Utf8(s.replace(from.as_str(), to.as_str())))
                }
                _ => Err(EngineError::TypeError(
                    "REPLACE expects VARCHAR arguments".to_string(),
                )),
            }
        }
    }
}

fn round_decimal_i128(value: i128, scale: u8, digits: i64) -> Result<i128> {
    let shift = i64::from(scale) - digits;
    if shift <= 0 {
        return Ok(value);
    }
    if shift >= 39 {
        return Ok(0);
    }
    let factor = pow10_i128(shift as u8)?;
    let f = factor as u128;
    let abs = value.unsigned_abs();
    let rounded_q = (abs + f / 2) / f;
    let mag = rounded_q
        .checked_mul(f)
        .ok_or_else(|| EngineError::ExecutionError("ROUND decimal overflow".to_string()))?;
    let signed = i128::try_from(mag)
        .map_err(|_| EngineError::ExecutionError("ROUND decimal overflow".to_string()))?;
    Ok(if value < 0 { -signed } else { signed })
}

/// Evaluates a pure scalar expression (used by constant folding during planning).
pub fn eval_constant_scalar(expr: &BoundExpr) -> Result<Option<ScalarValue>> {
    match expr {
        BoundExpr::Literal(v) => Ok(Some(v.clone())),
        BoundExpr::UnaryOp { op, expr, .. } => {
            let Some(v) = eval_constant_scalar(expr)? else {
                return Ok(None);
            };
            Ok(Some(eval_unary_scalar(*op, &v)?))
        }
        BoundExpr::BinaryOp {
            left, op, right, data_type
        } => {
            let (Some(l), Some(r)) = (eval_constant_scalar(left)?, eval_constant_scalar(right)?) else {
                return Ok(None);
            };
            Ok(Some(eval_binary_scalar(&l, *op, &r, data_type)?))
        }
        BoundExpr::Cast { expr, target_type } => {
            let Some(v) = eval_constant_scalar(expr)? else {
                return Ok(None);
            };
            Ok(Some(v.cast_to(target_type)?))
        }
        BoundExpr::ScalarFunc {
            func,
            args,
            data_type,
        } => {
            let mut vals = Vec::with_capacity(args.len());
            for a in args {
                let Some(v) = eval_constant_scalar(a)? else {
                    return Ok(None);
                };
                vals.push(v);
            }
            Ok(Some(eval_scalar_func_scalar(*func, &vals, data_type)?))
        }
        _ => Ok(None),
    }
}

fn eval_unary(
    op: UnaryOp,
    v: &ColumnVector,
    out_type: &LogicalType,
    len: usize,
) -> Result<ColumnVector> {
    if let ColumnVector::Constant { value, .. } = v {
        return Ok(ColumnVector::constant(eval_unary_scalar(op, value)?));
    }
    let mut scalars = Vec::with_capacity(len);
    for row in 0..len {
        scalars.push(eval_unary_scalar(op, &v.value_at(row))?);
    }
    scalars_to_vector(scalars, out_type)
}

pub fn eval_unary_scalar(op: UnaryOp, v: &ScalarValue) -> Result<ScalarValue> {
    if v.is_null() {
        return Ok(ScalarValue::Null);
    }
    match (op, v) {
        (UnaryOp::Not, ScalarValue::Boolean(b)) => Ok(ScalarValue::Boolean(!b)),
        (UnaryOp::Pos, other) => Ok(other.clone()),
        (UnaryOp::Neg, ScalarValue::Int32(x)) => x
            .checked_neg()
            .map(ScalarValue::Int32)
            .ok_or_else(|| EngineError::ExecutionError("INT32 negation overflow".to_string())),
        (UnaryOp::Neg, ScalarValue::Int64(x)) => x
            .checked_neg()
            .map(ScalarValue::Int64)
            .ok_or_else(|| EngineError::ExecutionError("INT64 negation overflow".to_string())),
        (UnaryOp::Neg, ScalarValue::Float64(x)) => Ok(ScalarValue::Float64(-x)),
        (UnaryOp::Neg, ScalarValue::Decimal64 { value, precision, scale }) => value
            .checked_neg()
            .map(|neg| ScalarValue::Decimal64 {
                value: neg,
                precision: *precision,
                scale: *scale,
            })
            .ok_or_else(|| EngineError::ExecutionError("DECIMAL negation overflow".to_string())),
        (UnaryOp::Neg, ScalarValue::Decimal128 { value, precision, scale }) => value
            .checked_neg()
            .map(|neg| ScalarValue::Decimal128 {
                value: neg,
                precision: *precision,
                scale: *scale,
            })
            .ok_or_else(|| EngineError::ExecutionError("DECIMAL128 negation overflow".to_string())),
        (UnaryOp::Neg, ScalarValue::Interval(iv)) => Ok(ScalarValue::Interval(iv.negated()?)),
        _ => Err(EngineError::TypeError(format!(
            "invalid unary op {op:?} on {}",
            v.logical_type()
        ))),
    }
}

fn eval_binary(
    lv: &ColumnVector,
    op: BinaryOp,
    rv: &ColumnVector,
    out_type: &LogicalType,
    len: usize,
) -> Result<ColumnVector> {
    if let (
        ColumnVector::Constant { value: l, .. },
        ColumnVector::Constant { value: r, .. },
    ) = (lv, rv)
    {
        return Ok(ColumnVector::constant(eval_binary_scalar(l, op, r, out_type)?));
    }

    // Fast path for flat `Int64` / `Date32` / `Decimal64` comparisons against a constant
    if let (
        ColumnVector::Flat {
            data: FlatData::Int64(vals),
            validity: lmask,
            ..
        },
        ColumnVector::Constant {
            value: ScalarValue::Int64(c),
            ..
        },
    ) = (lv, rv)
        && matches!(
            op,
            BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
        )
        && lmask.is_all_valid()
        && vals.len() >= len
    {
        let mut out = Vec::with_capacity(len);
        match op {
            BinaryOp::Eq => out.extend(vals[..len].iter().map(|&x| u8::from(x == *c))),
            BinaryOp::NotEq => out.extend(vals[..len].iter().map(|&x| u8::from(x != *c))),
            BinaryOp::Lt => out.extend(vals[..len].iter().map(|&x| u8::from(x < *c))),
            BinaryOp::LtEq => out.extend(vals[..len].iter().map(|&x| u8::from(x <= *c))),
            BinaryOp::Gt => out.extend(vals[..len].iter().map(|&x| u8::from(x > *c))),
            BinaryOp::GtEq => out.extend(vals[..len].iter().map(|&x| u8::from(x >= *c))),
            _ => unreachable!(),
        }
        return Ok(ColumnVector::flat(
            LogicalType::Boolean,
            FlatData::Bool(out),
            ValidityMask::all_valid(),
        ));
    }

    // Fast path for flat/dictionary `Decimal64` ± Constant(`Decimal64`) on matching scale (zero boxing!)
    if matches!(op, BinaryOp::Add | BinaryOp::Sub)
        && let LogicalType::Decimal64 { scale: ts, .. } = out_type
    {
        if let (Some((vals, sel, ls)), ColumnVector::Constant { value: ScalarValue::Decimal64 { value: c, scale: cs, .. }, .. }) = (as_all_valid_dec64(lv), rv)
            && ls == *cs
            && ls == *ts
        {
            let mut out = Vec::with_capacity(len);
            if op == BinaryOp::Add {
                match sel {
                    Some(s) => {
                        for &idx in s.iter().take(len) {
                            out.push(vals[idx as usize].checked_add(*c).ok_or_else(|| {
                                EngineError::ExecutionError("decimal arithmetic overflow".to_string())
                            })?);
                        }
                    }
                    None => {
                        for &x in &vals[..len] {
                            out.push(x.checked_add(*c).ok_or_else(|| {
                                EngineError::ExecutionError("decimal arithmetic overflow".to_string())
                            })?);
                        }
                    }
                }
            } else {
                match sel {
                    Some(s) => {
                        for &idx in s.iter().take(len) {
                            out.push(vals[idx as usize].checked_sub(*c).ok_or_else(|| {
                                EngineError::ExecutionError("decimal arithmetic overflow".to_string())
                            })?);
                        }
                    }
                    None => {
                        for &x in &vals[..len] {
                            out.push(x.checked_sub(*c).ok_or_else(|| {
                                EngineError::ExecutionError("decimal arithmetic overflow".to_string())
                            })?);
                        }
                    }
                }
            }
            return Ok(ColumnVector::flat(out_type.clone(), FlatData::Decimal64(out), ValidityMask::all_valid()));
        }
        if let (ColumnVector::Constant { value: ScalarValue::Decimal64 { value: c, scale: cs, .. }, .. }, Some((vals, sel, rs))) = (lv, as_all_valid_dec64(rv))
            && rs == *cs
            && rs == *ts
        {
            let mut out = Vec::with_capacity(len);
            if op == BinaryOp::Add {
                match sel {
                    Some(s) => {
                        for &idx in s.iter().take(len) {
                            out.push(c.checked_add(vals[idx as usize]).ok_or_else(|| {
                                EngineError::ExecutionError("decimal arithmetic overflow".to_string())
                            })?);
                        }
                    }
                    None => {
                        for &x in &vals[..len] {
                            out.push(c.checked_add(x).ok_or_else(|| {
                                EngineError::ExecutionError("decimal arithmetic overflow".to_string())
                            })?);
                        }
                    }
                }
            } else {
                match sel {
                    Some(s) => {
                        for &idx in s.iter().take(len) {
                            out.push(c.checked_sub(vals[idx as usize]).ok_or_else(|| {
                                EngineError::ExecutionError("decimal arithmetic overflow".to_string())
                            })?);
                        }
                    }
                    None => {
                        for &x in &vals[..len] {
                            out.push(c.checked_sub(x).ok_or_else(|| {
                                EngineError::ExecutionError("decimal arithmetic overflow".to_string())
                            })?);
                        }
                    }
                }
            }
            return Ok(ColumnVector::flat(out_type.clone(), FlatData::Decimal64(out), ValidityMask::all_valid()));
        }
    }

    // Fast path for flat/dictionary `Decimal64 * Decimal64 -> Decimal128` (zero boxing!)
    if op == BinaryOp::Mul
        && let LogicalType::Decimal128 { scale: ts, .. } = out_type
        && let (Some((lvals, lsel, ls)), Some((rvals, rsel, rs))) =
            (as_all_valid_dec64(lv), as_all_valid_dec64(rv))
        && ls.saturating_add(rs) == *ts
    {
        let mut out = Vec::with_capacity(len);
        match (lsel, rsel) {
            (None, None) => {
                for (&a, &b) in lvals[..len].iter().zip(rvals[..len].iter()) {
                    out.push(i128::from(a) * i128::from(b));
                }
            }
            (Some(ls_idx), None) => {
                for (&li, &b) in ls_idx.iter().take(len).zip(rvals[..len].iter()) {
                    out.push(i128::from(lvals[li as usize]) * i128::from(b));
                }
            }
            (None, Some(rs_idx)) => {
                for (&a, &ri) in lvals[..len].iter().zip(rs_idx.iter().take(len)) {
                    out.push(i128::from(a) * i128::from(rvals[ri as usize]));
                }
            }
            (Some(ls_idx), Some(rs_idx)) => {
                for (&li, &ri) in ls_idx.iter().take(len).zip(rs_idx.iter().take(len)) {
                    out.push(i128::from(lvals[li as usize]) * i128::from(rvals[ri as usize]));
                }
            }
        }
        return Ok(ColumnVector::flat(
            out_type.clone(),
            FlatData::Decimal128(out),
            ValidityMask::all_valid(),
        ));
    }

    let mut scalars = Vec::with_capacity(len);
    for row in 0..len {
        let l = lv.value_at(row);
        let r = rv.value_at(row);
        scalars.push(eval_binary_scalar(&l, op, &r, out_type)?);
    }
    scalars_to_vector(scalars, out_type)
}

#[inline]
fn as_all_valid_dec64(v: &ColumnVector) -> Option<(&[i64], Option<&[u32]>, u8)> {
    match v {
        ColumnVector::Flat {
            logical_type: LogicalType::Decimal64 { scale, .. },
            data: FlatData::Decimal64(vals),
            validity,
        } if validity.is_all_valid() => Some((vals, None, *scale)),
        ColumnVector::Dictionary {
            logical_type: LogicalType::Decimal64 { scale, .. },
            child,
            selection,
        } => match child.as_ref() {
            ColumnVector::Flat {
                data: FlatData::Decimal64(vals),
                validity,
                ..
            } if validity.is_all_valid() => Some((vals, Some(selection.as_slice()), *scale)),
            _ => None,
        },
        _ => None,
    }
}

pub fn eval_binary_scalar(
    l: &ScalarValue,
    op: BinaryOp,
    r: &ScalarValue,
    out_type: &LogicalType,
) -> Result<ScalarValue> {
    // 3VL logical operators
    match op {
        BinaryOp::And => {
            return Ok(match (l, r) {
                (ScalarValue::Boolean(false), _) | (_, ScalarValue::Boolean(false)) => {
                    ScalarValue::Boolean(false)
                }
                (ScalarValue::Boolean(true), ScalarValue::Boolean(true)) => {
                    ScalarValue::Boolean(true)
                }
                _ => ScalarValue::Null,
            });
        }
        BinaryOp::Or => {
            return Ok(match (l, r) {
                (ScalarValue::Boolean(true), _) | (_, ScalarValue::Boolean(true)) => {
                    ScalarValue::Boolean(true)
                }
                (ScalarValue::Boolean(false), ScalarValue::Boolean(false)) => {
                    ScalarValue::Boolean(false)
                }
                _ => ScalarValue::Null,
            });
        }
        _ => {}
    }

    if l.is_null() || r.is_null() {
        return Ok(ScalarValue::Null);
    }

    if op == BinaryOp::Concat {
        let mut s = l.format_display();
        s.push_str(&r.format_display());
        return Ok(ScalarValue::Utf8(s));
    }

    // Comparisons
    if matches!(
        op,
        BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
    ) {
        if let (ScalarValue::Float64(a), ScalarValue::Float64(b)) = (l, r) {
            let b = match op {
                BinaryOp::Eq => a == b,
                BinaryOp::NotEq => a != b,
                BinaryOp::Lt => a < b,
                BinaryOp::LtEq => a <= b,
                BinaryOp::Gt => a > b,
                BinaryOp::GtEq => a >= b,
                _ => unreachable!(),
            };
            return Ok(ScalarValue::Boolean(b));
        }
        let Some(ord) = l.partial_cmp_values(r)? else {
            return Ok(ScalarValue::Null);
        };
        let b = match op {
            BinaryOp::Eq => ord == Ordering::Equal,
            BinaryOp::NotEq => ord != Ordering::Equal,
            BinaryOp::Lt => ord == Ordering::Less,
            BinaryOp::LtEq => ord != Ordering::Greater,
            BinaryOp::Gt => ord == Ordering::Greater,
            BinaryOp::GtEq => ord != Ordering::Less,
            _ => unreachable!(),
        };
        return Ok(ScalarValue::Boolean(b));
    }

    // Calendar-aware DATE ± INTERVAL
    if let (ScalarValue::Date32(d), ScalarValue::Interval(iv)) = (l, r) {
        return match op {
            BinaryOp::Add => Ok(ScalarValue::Date32(date32_add_interval(*d, *iv)?)),
            BinaryOp::Sub => Ok(ScalarValue::Date32(date32_sub_interval(*d, *iv)?)),
            _ => Err(EngineError::TypeError(format!(
                "unsupported DATE/INTERVAL op {op:?}"
            ))),
        };
    }

    // Decimal multiplication using i128 intermediate
    if matches!(op, BinaryOp::Mul) {
        match (l, r, out_type) {
            (
                ScalarValue::Decimal64 { value: v1, scale: s1, .. },
                ScalarValue::Decimal64 { value: v2, scale: s2, .. },
                LogicalType::Decimal128 { precision: op_p, scale: op_s },
            ) => {
                let prod = i128::from(*v1)
                    .checked_mul(i128::from(*v2))
                    .ok_or_else(|| EngineError::ExecutionError("decimal mul overflow".to_string()))?;
                let adjusted = rescale_decimal128(prod, s1.saturating_add(*s2), *op_s)?;
                return Ok(ScalarValue::Decimal128 {
                    value: adjusted,
                    precision: *op_p,
                    scale: *op_s,
                });
            }
            (
                ScalarValue::Decimal128 { value: v1, scale: s1, .. },
                ScalarValue::Decimal64 { value: v2, scale: s2, .. },
                LogicalType::Decimal128 { precision: op_p, scale: op_s },
            )
            | (
                ScalarValue::Decimal64 { value: v2, scale: s2, .. },
                ScalarValue::Decimal128 { value: v1, scale: s1, .. },
                LogicalType::Decimal128 { precision: op_p, scale: op_s },
            ) => {
                let prod = (*v1)
                    .checked_mul(i128::from(*v2))
                    .ok_or_else(|| EngineError::ExecutionError("decimal128 mul overflow".to_string()))?;
                let adjusted = rescale_decimal128(prod, s1.saturating_add(*s2), *op_s)?;
                return Ok(ScalarValue::Decimal128 {
                    value: adjusted,
                    precision: *op_p,
                    scale: *op_s,
                });
            }
            (
                ScalarValue::Decimal64 { value: v1, scale: s1, .. },
                ScalarValue::Decimal64 { value: v2, scale: s2, .. },
                LogicalType::Decimal64 { precision: op_p, scale: op_s },
            ) => {
                let prod = i128::from(*v1)
                    .checked_mul(i128::from(*v2))
                    .ok_or_else(|| EngineError::ExecutionError("decimal mul overflow".to_string()))?;
                let raw_scale = s1.saturating_add(*s2);
                let adjusted = if raw_scale == *op_s {
                    prod
                } else if raw_scale > *op_s {
                    let div = pow10_i128(raw_scale - *op_s)?;
                    prod / div
                } else {
                    prod * pow10_i128(*op_s - raw_scale)?
                };
                let value = i64::try_from(adjusted).map_err(|_| {
                    EngineError::ExecutionError("decimal mul result overflows Decimal64".to_string())
                })?;
                return Ok(ScalarValue::Decimal64 {
                    value,
                    precision: *op_p,
                    scale: *op_s,
                });
            }
            (
                ScalarValue::Decimal64 { value: v1, scale: s1, .. },
                ScalarValue::Int64(v2),
                LogicalType::Decimal64 { precision: op_p, scale: op_s },
            )
            | (
                ScalarValue::Int64(v2),
                ScalarValue::Decimal64 { value: v1, scale: s1, .. },
                LogicalType::Decimal64 { precision: op_p, scale: op_s },
            ) => {
                let prod = i128::from(*v1)
                    .checked_mul(i128::from(*v2))
                    .ok_or_else(|| EngineError::ExecutionError("decimal mul overflow".to_string()))?;
                let value = i64::try_from(prod).map_err(|_| {
                    EngineError::ExecutionError("decimal mul result overflows Decimal64".to_string())
                })?;
                let scaled = rescale_decimal(value, *s1, *op_s)?;
                return Ok(ScalarValue::Decimal64 {
                    value: scaled,
                    precision: *op_p,
                    scale: *op_s,
                });
            }
            _ => {}
        }
    }

    match (l, r) {
        (ScalarValue::Int32(a), ScalarValue::Int32(b)) => int32_arith(*a, *b, op),
        (ScalarValue::Int64(a), ScalarValue::Int64(b)) => int64_arith(*a, *b, op),
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => float64_arith(*a, *b, op),
        (
            ScalarValue::Decimal128 { value: v1, scale: s1, .. },
            ScalarValue::Decimal128 { value: v2, scale: s2, .. },
        ) => {
            let (tp, ts) = match out_type {
                LogicalType::Decimal128 { precision, scale } => (*precision, *scale),
                _ => (38, (*s1).max(*s2)),
            };
            let a = rescale_decimal128(*v1, *s1, ts)?;
            let b = rescale_decimal128(*v2, *s2, ts)?;
            let res = match op {
                BinaryOp::Add => a.checked_add(b),
                BinaryOp::Sub => a.checked_sub(b),
                BinaryOp::Mul => {
                    let prod = a.checked_mul(b).ok_or_else(|| {
                        EngineError::ExecutionError("decimal128 mul overflow".to_string())
                    })?;
                    return Ok(ScalarValue::Decimal128 {
                        value: rescale_decimal128(prod, ts.saturating_add(ts), ts)?,
                        precision: tp,
                        scale: ts,
                    });
                }
                BinaryOp::Div => {
                    if b == 0 {
                        return Err(EngineError::ExecutionError("division by zero".to_string()));
                    }
                    a.checked_mul(pow10_i128(ts)?).and_then(|num| num.checked_div(b))
                }
                BinaryOp::Mod => {
                    if b == 0 {
                        return Err(EngineError::ExecutionError("modulo by zero".to_string()));
                    }
                    a.checked_rem(b)
                }
                _ => None,
            }
            .ok_or_else(|| EngineError::ExecutionError("decimal128 arithmetic overflow".to_string()))?;
            Ok(ScalarValue::Decimal128 {
                value: res,
                precision: tp,
                scale: ts,
            })
        }
        (
            ScalarValue::Decimal64 { value: v1, scale: s1, .. },
            ScalarValue::Decimal64 { value: v2, scale: s2, .. },
        ) => {
            let (tp, ts) = match out_type {
                LogicalType::Decimal64 { precision, scale } => (*precision, *scale),
                _ => (18, (*s1).max(*s2)),
            };
            let a = rescale_decimal(*v1, *s1, ts)?;
            let b = rescale_decimal(*v2, *s2, ts)?;
            let res = match op {
                BinaryOp::Add => a.checked_add(b),
                BinaryOp::Sub => a.checked_sub(b),
                BinaryOp::Div => {
                    if b == 0 {
                        return Err(EngineError::ExecutionError("division by zero".to_string()));
                    }
                    let scaled = i128::from(a).checked_mul(pow10_i128(ts)?).ok_or_else(|| {
                        EngineError::ExecutionError("decimal division overflow".to_string())
                    })?;
                    let q = scaled / i128::from(b);
                    i64::try_from(q).ok()
                }
                BinaryOp::Mod => {
                    if b == 0 {
                        return Err(EngineError::ExecutionError("modulo by zero".to_string()));
                    }
                    a.checked_rem(b)
                }
                _ => None,
            }
            .ok_or_else(|| EngineError::ExecutionError("decimal arithmetic overflow".to_string()))?;
            Ok(ScalarValue::Decimal64 {
                value: res,
                precision: tp,
                scale: ts,
            })
        }
        _ => {
            let lc = l.cast_to(out_type)?;
            let rc = r.cast_to(out_type)?;
            eval_binary_scalar(&lc, op, &rc, out_type)
        }
    }
}

fn int32_arith(a: i32, b: i32, op: BinaryOp) -> Result<ScalarValue> {
    match op {
        BinaryOp::Add => a.checked_add(b).map(ScalarValue::Int32),
        BinaryOp::Sub => a.checked_sub(b).map(ScalarValue::Int32),
        BinaryOp::Mul => a.checked_mul(b).map(ScalarValue::Int32),
        BinaryOp::Div => {
            if b == 0 {
                return Err(EngineError::ExecutionError("division by zero".to_string()));
            }
            a.checked_div(b).map(ScalarValue::Int32)
        }
        BinaryOp::Mod => {
            if b == 0 {
                return Err(EngineError::ExecutionError("modulo by zero".to_string()));
            }
            a.checked_rem(b).map(ScalarValue::Int32)
        }
        _ => None,
    }
    .ok_or_else(|| EngineError::ExecutionError("INT32 arithmetic overflow".to_string()))
}

fn int64_arith(a: i64, b: i64, op: BinaryOp) -> Result<ScalarValue> {
    match op {
        BinaryOp::Add => a.checked_add(b).map(ScalarValue::Int64),
        BinaryOp::Sub => a.checked_sub(b).map(ScalarValue::Int64),
        BinaryOp::Mul => a.checked_mul(b).map(ScalarValue::Int64),
        BinaryOp::Div => {
            if b == 0 {
                return Err(EngineError::ExecutionError("division by zero".to_string()));
            }
            a.checked_div(b).map(ScalarValue::Int64)
        }
        BinaryOp::Mod => {
            if b == 0 {
                return Err(EngineError::ExecutionError("modulo by zero".to_string()));
            }
            a.checked_rem(b).map(ScalarValue::Int64)
        }
        _ => None,
    }
    .ok_or_else(|| EngineError::ExecutionError("INT64 arithmetic overflow".to_string()))
}

fn float64_arith(a: f64, b: f64, op: BinaryOp) -> Result<ScalarValue> {
    match op {
        BinaryOp::Add => Ok(ScalarValue::Float64(a + b)),
        BinaryOp::Sub => Ok(ScalarValue::Float64(a - b)),
        BinaryOp::Mul => Ok(ScalarValue::Float64(a * b)),
        BinaryOp::Div => {
            if b == 0.0 {
                return Err(EngineError::ExecutionError("division by zero".to_string()));
            }
            Ok(ScalarValue::Float64(a / b))
        }
        BinaryOp::Mod => {
            if b == 0.0 {
                return Err(EngineError::ExecutionError("modulo by zero".to_string()));
            }
            Ok(ScalarValue::Float64(a % b))
        }
        _ => Err(EngineError::TypeError("unsupported float op".to_string())),
    }
}

/// Converts a slice of `ScalarValue` into a contiguous `ColumnVector::Flat`.
pub fn scalars_to_vector(values: Vec<ScalarValue>, logical_type: &LogicalType) -> Result<ColumnVector> {
    let len = values.len();
    let mut validity = ValidityMask::all_valid();
    let data = match logical_type {
        LogicalType::Boolean => {
            let mut v = Vec::with_capacity(len);
            for (i, s) in values.into_iter().enumerate() {
                match s {
                    ScalarValue::Boolean(b) => v.push(u8::from(b)),
                    ScalarValue::Null => {
                        v.push(0);
                        validity.set_null(i);
                    }
                    other => {
                        return Err(EngineError::TypeError(format!(
                            "expected BOOLEAN, got {}",
                            other.logical_type()
                        )));
                    }
                }
            }
            FlatData::Bool(v)
        }
        LogicalType::Int32 => {
            let mut v = Vec::with_capacity(len);
            for (i, s) in values.into_iter().enumerate() {
                match s {
                    ScalarValue::Int32(x) => v.push(x),
                    ScalarValue::Null => {
                        v.push(0);
                        validity.set_null(i);
                    }
                    other => {
                        return Err(EngineError::TypeError(format!(
                            "expected INT32, got {}",
                            other.logical_type()
                        )));
                    }
                }
            }
            FlatData::Int32(v)
        }
        LogicalType::Int64 => {
            let mut v = Vec::with_capacity(len);
            for (i, s) in values.into_iter().enumerate() {
                match s {
                    ScalarValue::Int64(x) => v.push(x),
                    ScalarValue::Null => {
                        v.push(0);
                        validity.set_null(i);
                    }
                    other => {
                        return Err(EngineError::TypeError(format!(
                            "expected INT64, got {}",
                            other.logical_type()
                        )));
                    }
                }
            }
            FlatData::Int64(v)
        }
        LogicalType::Float64 => {
            let mut v = Vec::with_capacity(len);
            for (i, s) in values.into_iter().enumerate() {
                match s {
                    ScalarValue::Float64(x) => v.push(x),
                    ScalarValue::Null => {
                        v.push(0.0);
                        validity.set_null(i);
                    }
                    other => {
                        return Err(EngineError::TypeError(format!(
                            "expected FLOAT64, got {}",
                            other.logical_type()
                        )));
                    }
                }
            }
            FlatData::Float64(v)
        }
        LogicalType::Decimal64 { scale: target_s, .. } => {
            let mut v = Vec::with_capacity(len);
            for (i, s) in values.into_iter().enumerate() {
                match s {
                    ScalarValue::Decimal64 { value, scale, .. } => {
                        v.push(rescale_decimal(value, scale, *target_s)?);
                    }
                    ScalarValue::Null => {
                        v.push(0);
                        validity.set_null(i);
                    }
                    other => {
                        return Err(EngineError::TypeError(format!(
                            "expected DECIMAL, got {}",
                            other.logical_type()
                        )));
                    }
                }
            }
            FlatData::Decimal64(v)
        }
        LogicalType::Decimal128 { scale: target_s, .. } => {
            let mut v = Vec::with_capacity(len);
            for (i, s) in values.into_iter().enumerate() {
                match s {
                    ScalarValue::Decimal128 { value, scale, .. } => {
                        v.push(rescale_decimal128(value, scale, *target_s)?);
                    }
                    ScalarValue::Decimal64 { value, scale, .. } => {
                        v.push(rescale_decimal128(i128::from(value), scale, *target_s)?);
                    }
                    ScalarValue::Null => {
                        v.push(0);
                        validity.set_null(i);
                    }
                    other => {
                        return Err(EngineError::TypeError(format!(
                            "expected DECIMAL128, got {}",
                            other.logical_type()
                        )));
                    }
                }
            }
            FlatData::Decimal128(v)
        }
        LogicalType::Date32 => {
            let mut v = Vec::with_capacity(len);
            for (i, s) in values.into_iter().enumerate() {
                match s {
                    ScalarValue::Date32(x) => v.push(x),
                    ScalarValue::Null => {
                        v.push(0);
                        validity.set_null(i);
                    }
                    other => {
                        return Err(EngineError::TypeError(format!(
                            "expected DATE, got {}",
                            other.logical_type()
                        )));
                    }
                }
            }
            FlatData::Date32(v)
        }
        LogicalType::Interval => {
            let mut v = Vec::with_capacity(len);
            for (i, s) in values.into_iter().enumerate() {
                match s {
                    ScalarValue::Interval(x) => v.push(x),
                    ScalarValue::Null => {
                        v.push(crate::types::IntervalValue::from_days(0));
                        validity.set_null(i);
                    }
                    other => {
                        return Err(EngineError::TypeError(format!(
                            "expected INTERVAL, got {}",
                            other.logical_type()
                        )));
                    }
                }
            }
            FlatData::Interval(v)
        }
        LogicalType::Utf8 => {
            let mut buf = StringBuffer::with_capacity(len, len * 8);
            for (i, s) in values.into_iter().enumerate() {
                match s {
                    ScalarValue::Utf8(x) => buf.push(&x),
                    ScalarValue::Null => {
                        buf.push_empty();
                        validity.set_null(i);
                    }
                    other => {
                        return Err(EngineError::TypeError(format!(
                            "expected VARCHAR, got {}",
                            other.logical_type()
                        )));
                    }
                }
            }
            FlatData::Utf8(buf)
        }
        LogicalType::Null => FlatData::Null(len),
    };
    validity.compact(len);
    Ok(ColumnVector::flat(logical_type.clone(), data, validity))
}

/// Simple SQL LIKE matcher supporting `%` (any sequence) and `_` (any single char).
pub fn sql_like_match(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '%' ) {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if pi < p.len() && (p[pi] == '_' || p[pi] == t[ti]) {
            ti += 1;
            pi += 1;
        } else if let Some(sp) = star_pi {
            star_ti += 1;
            ti = star_ti;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sql_like_match() {
        assert!(sql_like_match("BUILDING", "BUILD%"));
        assert!(sql_like_match("BUILDING", "%LD_NG"));
        assert!(!sql_like_match("AUTOMOBILE", "BUILD%"));
        assert!(sql_like_match("", "%"));
    }

    #[test]
    fn test_3vl_logic() {
        let null = ScalarValue::Null;
        let t = ScalarValue::Boolean(true);
        let f = ScalarValue::Boolean(false);
        assert_eq!(eval_binary_scalar(&null, BinaryOp::And, &f, &LogicalType::Boolean).unwrap(), f);
        assert_eq!(eval_binary_scalar(&null, BinaryOp::And, &t, &LogicalType::Boolean).unwrap(), null);
        assert_eq!(eval_binary_scalar(&null, BinaryOp::Or, &t, &LogicalType::Boolean).unwrap(), t);
        assert_eq!(eval_binary_scalar(&null, BinaryOp::Or, &f, &LogicalType::Boolean).unwrap(), null);
        assert_eq!(eval_unary_scalar(UnaryOp::Not, &null).unwrap(), null);
    }
}
