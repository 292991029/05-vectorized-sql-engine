use crate::error::{EngineError, Result, Span};
use crate::sql::token::{Keyword, Token, TokenKind};

pub fn tokenize(input: &str) -> Result<Vec<Token>> {
    let mut lexer = Lexer::new(input);
    lexer.tokenize_all()
}

struct Lexer<'a> {
    input: &'a str,
    bytes: &'a [u8],
    offset: usize,
    line: usize,
    col: usize,
}

impl<'a> Lexer<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            offset: 0,
            line: 1,
            col: 1,
        }
    }

    fn current_span(&self) -> Span {
        Span::new(self.line, self.col, self.offset)
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.offset).copied()
    }

    fn peek_next(&self) -> Option<u8> {
        self.bytes.get(self.offset + 1).copied()
    }

    fn advance_byte(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.offset += 1;
        if b == b'\n' {
            self.line += 1;
            self.col = 1;
        } else {
            self.col += 1;
        }
        Some(b)
    }

    fn advance_char(&mut self) -> Option<char> {
        let ch = self.input[self.offset..].chars().next()?;
        self.offset += ch.len_utf8();
        if ch == '\n' {
            self.line += 1;
            self.col = 1;
        } else {
            self.col += 1;
        }
        Some(ch)
    }

    fn skip_whitespace_and_comments(&mut self) -> Result<()> {
        loop {
            match self.peek() {
                Some(b' ' | b'\t' | b'\r' | b'\n') => {
                    self.advance_byte();
                }
                Some(b'-') if self.peek_next() == Some(b'-') => {
                    self.advance_byte();
                    self.advance_byte();
                    while let Some(b) = self.peek() {
                        if b == b'\n' {
                            break;
                        }
                        self.advance_byte();
                    }
                }
                Some(b'/') if self.peek_next() == Some(b'*') => {
                    let start = self.current_span();
                    self.advance_byte();
                    self.advance_byte();
                    let mut closed = false;
                    while let Some(b) = self.peek() {
                        if b == b'*' && self.peek_next() == Some(b'/') {
                            self.advance_byte();
                            self.advance_byte();
                            closed = true;
                            break;
                        }
                        self.advance_byte();
                    }
                    if !closed {
                        return Err(EngineError::LexError {
                            message: "unterminated block comment".to_string(),
                            span: start,
                        });
                    }
                }
                _ => break,
            }
        }
        Ok(())
    }

    fn tokenize_all(&mut self) -> Result<Vec<Token>> {
        let mut tokens = Vec::new();
        loop {
            self.skip_whitespace_and_comments()?;
            let span = self.current_span();
            let Some(b) = self.peek() else {
                tokens.push(Token::new(TokenKind::Eof, span));
                break;
            };

            let kind = match b {
                b'\'' => self.lex_string(span)?,
                b'"' => self.lex_quoted_ident(span)?,
                b'0'..=b'9' => self.lex_number(),
                b'a'..=b'z' | b'A'..=b'Z' | b'_' => self.lex_ident_or_keyword(),
                b'=' => {
                    self.advance_byte();
                    TokenKind::Eq
                }
                b'!' => {
                    self.advance_byte();
                    if self.peek() == Some(b'=') {
                        self.advance_byte();
                        TokenKind::NotEq
                    } else {
                        return Err(EngineError::LexError {
                            message: "unexpected character '!', expected '!='".to_string(),
                            span,
                        });
                    }
                }
                b'<' => {
                    self.advance_byte();
                    match self.peek() {
                        Some(b'=') => {
                            self.advance_byte();
                            TokenKind::LtEq
                        }
                        Some(b'>') => {
                            self.advance_byte();
                            TokenKind::NotEq
                        }
                        _ => TokenKind::Lt,
                    }
                }
                b'>' => {
                    self.advance_byte();
                    if self.peek() == Some(b'=') {
                        self.advance_byte();
                        TokenKind::GtEq
                    } else {
                        TokenKind::Gt
                    }
                }
                b'+' => {
                    self.advance_byte();
                    TokenKind::Plus
                }
                b'-' => {
                    self.advance_byte();
                    TokenKind::Minus
                }
                b'*' => {
                    self.advance_byte();
                    TokenKind::Star
                }
                b'/' => {
                    self.advance_byte();
                    TokenKind::Slash
                }
                b'%' => {
                    self.advance_byte();
                    TokenKind::Percent
                }
                b'|' => {
                    self.advance_byte();
                    if self.peek() == Some(b'|') {
                        self.advance_byte();
                        TokenKind::Concat
                    } else {
                        return Err(EngineError::LexError {
                            message: "unexpected character '|', expected '||'".to_string(),
                            span,
                        });
                    }
                }
                b'.' => {
                    self.advance_byte();
                    TokenKind::Dot
                }
                b',' => {
                    self.advance_byte();
                    TokenKind::Comma
                }
                b'(' => {
                    self.advance_byte();
                    TokenKind::LParen
                }
                b')' => {
                    self.advance_byte();
                    TokenKind::RParen
                }
                b';' => {
                    self.advance_byte();
                    TokenKind::Semicolon
                }
                _ => {
                    let ch = self.advance_char().unwrap_or('?');
                    return Err(EngineError::LexError {
                        message: format!("unexpected character '{ch}'"),
                        span,
                    });
                }
            };

            tokens.push(Token::new(kind, span));
        }
        Ok(tokens)
    }

    fn lex_string(&mut self, start: Span) -> Result<TokenKind> {
        self.advance_byte(); // opening '\''
        let mut s = String::new();
        loop {
            let Some(ch) = self.advance_char() else {
                return Err(EngineError::LexError {
                    message: "unterminated string literal".to_string(),
                    span: start,
                });
            };
            if ch == '\'' {
                if self.peek() == Some(b'\'') {
                    self.advance_byte();
                    s.push('\'');
                } else {
                    break;
                }
            } else {
                s.push(ch);
            }
        }
        Ok(TokenKind::StringLit(s))
    }

    fn lex_quoted_ident(&mut self, start: Span) -> Result<TokenKind> {
        self.advance_byte(); // opening '"'
        let mut s = String::new();
        loop {
            let Some(ch) = self.advance_char() else {
                return Err(EngineError::LexError {
                    message: "unterminated quoted identifier".to_string(),
                    span: start,
                });
            };
            if ch == '"' {
                if self.peek() == Some(b'"') {
                    self.advance_byte();
                    s.push('"');
                } else {
                    break;
                }
            } else {
                s.push(ch);
            }
        }
        Ok(TokenKind::Ident(s))
    }

    fn lex_number(&mut self) -> TokenKind {
        let start = self.offset;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.advance_byte();
        }
        let mut is_decimal = false;
        if self.peek() == Some(b'.') && matches!(self.peek_next(), Some(b'0'..=b'9')) {
            is_decimal = true;
            self.advance_byte();
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.advance_byte();
            }
        }
        let mut is_float = false;
        if matches!(self.peek(), Some(b'e' | b'E')) {
            let exp_pos = self.offset;
            let mut look = self.offset + 1;
            if matches!(self.bytes.get(look), Some(b'+' | b'-')) {
                look += 1;
            }
            if matches!(self.bytes.get(look), Some(b'0'..=b'9')) {
                is_float = true;
                self.offset = look;
                self.col += look - exp_pos;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.advance_byte();
                }
            }
        }
        let text = self.input[start..self.offset].to_string();
        if is_float {
            TokenKind::Float(text)
        } else if is_decimal {
            TokenKind::Decimal(text)
        } else {
            TokenKind::Integer(text)
        }
    }

    fn lex_ident_or_keyword(&mut self) -> TokenKind {
        let start = self.offset;
        while matches!(self.peek(), Some(b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_')) {
            self.advance_byte();
        }
        let text = &self.input[start..self.offset];
        if let Some(kw) = Keyword::from_ident(text) {
            TokenKind::Keyword(kw)
        } else {
            TokenKind::Ident(text.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lexer_spans_comments_and_escapes() {
        let sql = "SELECT 'it''s' -- comment\n/* block */ FROM t WHERE x >= 10.50 @";
        let err = tokenize(sql).unwrap_err();
        match err {
            EngineError::LexError { span, .. } => {
                assert_eq!(span.line, 2);
                assert_eq!(span.col, 37);
            }
            _ => panic!("expected LexError"),
        }

        let ok = tokenize("SELECT 'it''s', 42, 3.14 FROM t").unwrap();
        assert_eq!(ok[1].kind, TokenKind::StringLit("it's".to_string()));
        assert_eq!(ok[3].kind, TokenKind::Integer("42".to_string()));
        assert_eq!(ok[5].kind, TokenKind::Decimal("3.14".to_string()));
    }
}
