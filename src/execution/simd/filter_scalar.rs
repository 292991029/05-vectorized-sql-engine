use crate::sql::ast::BinaryOp;
use crate::types::StringBuffer;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimdCmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl SimdCmpOp {
    pub fn from_binary_op(op: BinaryOp) -> Option<Self> {
        match op {
            BinaryOp::Eq => Some(Self::Eq),
            BinaryOp::NotEq => Some(Self::NotEq),
            BinaryOp::Lt => Some(Self::Lt),
            BinaryOp::LtEq => Some(Self::LtEq),
            BinaryOp::Gt => Some(Self::Gt),
            BinaryOp::GtEq => Some(Self::GtEq),
            _ => None,
        }
    }

    pub fn flip(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
            other => other,
        }
    }
}

/// Safe scalar reference implementation for `i32` / `Date32` filtering.
pub fn filter_i32_scalar(data: &[i32], rhs: i32, op: SimdCmpOp, out: &mut Vec<u32>) {
    out.clear();
    match op {
        SimdCmpOp::Eq => {
            for (i, &x) in data.iter().enumerate() {
                if x == rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::NotEq => {
            for (i, &x) in data.iter().enumerate() {
                if x != rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::Lt => {
            for (i, &x) in data.iter().enumerate() {
                if x < rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::LtEq => {
            for (i, &x) in data.iter().enumerate() {
                if x <= rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::Gt => {
            for (i, &x) in data.iter().enumerate() {
                if x > rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::GtEq => {
            for (i, &x) in data.iter().enumerate() {
                if x >= rhs {
                    out.push(i as u32);
                }
            }
        }
    }
}

/// Safe scalar reference implementation for `i64` / `Decimal64` filtering.
pub fn filter_i64_scalar(data: &[i64], rhs: i64, op: SimdCmpOp, out: &mut Vec<u32>) {
    out.clear();
    match op {
        SimdCmpOp::Eq => {
            for (i, &x) in data.iter().enumerate() {
                if x == rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::NotEq => {
            for (i, &x) in data.iter().enumerate() {
                if x != rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::Lt => {
            for (i, &x) in data.iter().enumerate() {
                if x < rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::LtEq => {
            for (i, &x) in data.iter().enumerate() {
                if x <= rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::Gt => {
            for (i, &x) in data.iter().enumerate() {
                if x > rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::GtEq => {
            for (i, &x) in data.iter().enumerate() {
                if x >= rhs {
                    out.push(i as u32);
                }
            }
        }
    }
}

/// Safe scalar reference implementation for `f64` filtering.
pub fn filter_f64_scalar(data: &[f64], rhs: f64, op: SimdCmpOp, out: &mut Vec<u32>) {
    out.clear();
    match op {
        SimdCmpOp::Eq => {
            for (i, &x) in data.iter().enumerate() {
                if x == rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::NotEq => {
            for (i, &x) in data.iter().enumerate() {
                if x != rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::Lt => {
            for (i, &x) in data.iter().enumerate() {
                if x < rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::LtEq => {
            for (i, &x) in data.iter().enumerate() {
                if x <= rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::Gt => {
            for (i, &x) in data.iter().enumerate() {
                if x > rhs {
                    out.push(i as u32);
                }
            }
        }
        SimdCmpOp::GtEq => {
            for (i, &x) in data.iter().enumerate() {
                if x >= rhs {
                    out.push(i as u32);
                }
            }
        }
    }
}

/// Selection-indexed `i32` / `Date32` filter: emits local positions `0..sel.len()`.
pub fn filter_i32_with_sel(
    data: &[i32],
    sel: &[u32],
    rhs: i32,
    op: SimdCmpOp,
    out: &mut Vec<u32>,
) {
    out.clear();
    match op {
        SimdCmpOp::Eq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] == rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::NotEq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] != rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::Lt => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] < rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::LtEq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] <= rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::Gt => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] > rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::GtEq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] >= rhs {
                    out.push(pos as u32);
                }
            }
        }
    }
}

/// Selection-indexed `i64` / `Decimal64` filter: emits local positions `0..sel.len()`.
pub fn filter_i64_with_sel(
    data: &[i64],
    sel: &[u32],
    rhs: i64,
    op: SimdCmpOp,
    out: &mut Vec<u32>,
) {
    out.clear();
    match op {
        SimdCmpOp::Eq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] == rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::NotEq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] != rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::Lt => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] < rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::LtEq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] <= rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::Gt => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] > rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::GtEq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] >= rhs {
                    out.push(pos as u32);
                }
            }
        }
    }
}

/// Selection-indexed `f64` filter: emits local positions `0..sel.len()`.
pub fn filter_f64_with_sel(
    data: &[f64],
    sel: &[u32],
    rhs: f64,
    op: SimdCmpOp,
    out: &mut Vec<u32>,
) {
    out.clear();
    match op {
        SimdCmpOp::Eq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] == rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::NotEq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] != rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::Lt => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] < rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::LtEq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] <= rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::Gt => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] > rhs {
                    out.push(pos as u32);
                }
            }
        }
        SimdCmpOp::GtEq => {
            for (pos, &phys) in sel.iter().enumerate() {
                if data[phys as usize] >= rhs {
                    out.push(pos as u32);
                }
            }
        }
    }
}

/// Zero-allocation byte-slice equality filter on contiguous `StringBuffer`.
pub fn filter_utf8_eq_with_sel(
    buf: &StringBuffer,
    sel: Option<&[u32]>,
    len: usize,
    rhs: &[u8],
    negated: bool,
    out: &mut Vec<u32>,
) {
    out.clear();
    let data = &buf.data;
    let offsets = &buf.offsets;
    match sel {
        Some(indices) => {
            for (pos, &phys) in indices.iter().enumerate() {
                let pi = phys as usize;
                let s = offsets[pi] as usize;
                let e = offsets[pi + 1] as usize;
                let eq = &data[s..e] == rhs;
                if eq != negated {
                    out.push(pos as u32);
                }
            }
        }
        None => {
            for row in 0..len {
                let s = offsets[row] as usize;
                let e = offsets[row + 1] as usize;
                let eq = &data[s..e] == rhs;
                if eq != negated {
                    out.push(row as u32);
                }
            }
        }
    }
}
