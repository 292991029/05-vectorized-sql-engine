use thiserror::Error;

/// Source span inside a SQL string for accurate error reporting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub line: usize,
    pub col: usize,
    pub offset: usize,
}

impl Span {
    pub fn new(line: usize, col: usize, offset: usize) -> Self {
        Self { line, col, offset }
    }
}

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("Lex error at {line}:{col}: {message}", line = span.line, col = span.col)]
    LexError { message: String, span: Span },

    #[error("Parse error at {line}:{col}: {message}", line = span.line, col = span.col)]
    ParseError { message: String, span: Span },

    #[error("Bind error: {0}")]
    BindError(String),

    #[error("Storage error: {0}")]
    StorageError(String),

    #[error("Execution error: {0}")]
    ExecutionError(String),

    #[error("Type error: {0}")]
    TypeError(String),

    #[error("I/O error: {0}")]
    IoError(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, EngineError>;

/// Formats an error alongside the offending SQL line and caret indicator when a span is present.
pub fn format_error_with_sql(sql: &str, err: &EngineError) -> String {
    let span = match err {
        EngineError::LexError { span, .. } | EngineError::ParseError { span, .. } => Some(*span),
        _ => None,
    };

    let Some(span) = span else {
        return err.to_string();
    };

    let line_text = sql.lines().nth(span.line.saturating_sub(1)).unwrap_or("");
    let line_num = span.line.to_string();
    let pad = " ".repeat(line_num.len());
    let caret_pad = " ".repeat(span.col.saturating_sub(1));

    format!("{err}\n{pad} |\n{line_num} | {line_text}\n{pad} | {caret_pad}^")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_error_with_sql_caret() {
        let sql = "SELECT a\nFROM t WHERE x = @";
        let err = EngineError::LexError {
            message: "unexpected character '@'".to_string(),
            span: Span::new(2, 18, 26),
        };
        let rendered = format_error_with_sql(sql, &err);
        assert!(rendered.contains("Lex error at 2:18"));
        assert!(rendered.contains("2 | FROM t WHERE x = @"));
        assert!(rendered.contains("                 ^"));
    }

    #[test]
    fn test_format_error_without_span() {
        let err = EngineError::BindError("unknown column 'foo'".to_string());
        let rendered = format_error_with_sql("SELECT foo FROM t", &err);
        assert_eq!(rendered, "Bind error: unknown column 'foo'");
    }
}
