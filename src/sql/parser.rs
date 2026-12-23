use crate::error::{EngineError, Result, Span};
use crate::sql::ast::{
    BinaryOp, Cte, ExplainMode, Expr, IntervalUnit, JoinType, OrderByItem, SelectItem, SelectStmt,
    Statement, TableFactor, UnaryOp, WindowSpec,
};
use crate::sql::lexer::tokenize;
use crate::sql::token::{Keyword, Token, TokenKind};
use crate::types::LogicalType;

pub fn parse_sql(sql: &str) -> Result<Statement> {
    let tokens = tokenize(sql)?;
    let mut parser = Parser::new(tokens);
    let stmt = parser.parse_statement()?;
    if parser.match_kind(&TokenKind::Semicolon) {}
    if !matches!(parser.peek().kind, TokenKind::Eof) {
        let tok = parser.peek();
        return Err(EngineError::ParseError {
            message: format!("unexpected token {:?}", tok.kind),
            span: tok.span,
        });
    }
    Ok(stmt)
}

const MAX_PARSE_DEPTH: usize = 48;

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    depth: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self {
        Self {
            tokens,
            pos: 0,
            depth: 0,
        }
    }

    fn enter_depth(&mut self, span: Span) -> Result<()> {
        if self.depth >= MAX_PARSE_DEPTH {
            return Err(EngineError::ParseError {
                message: format!("maximum SQL nesting depth ({MAX_PARSE_DEPTH}) exceeded"),
                span,
            });
        }
        self.depth += 1;
        Ok(())
    }

    fn leave_depth(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn peek(&self) -> &Token {
        self.tokens
            .get(self.pos)
            .unwrap_or_else(|| &self.tokens[self.tokens.len() - 1])
    }

    fn peek_offset(&self, offset: usize) -> Option<&Token> {
        self.tokens.get(self.pos + offset)
    }

    fn advance(&mut self) -> Token {
        let tok = self.peek().clone();
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        tok
    }

    fn is_keyword(&self, kw: Keyword) -> bool {
        matches!(&self.peek().kind, TokenKind::Keyword(k) if *k == kw)
    }

    fn match_keyword(&mut self, kw: Keyword) -> bool {
        if self.is_keyword(kw) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_keyword(&mut self, kw: Keyword) -> Result<Span> {
        if self.is_keyword(kw.clone()) {
            Ok(self.advance().span)
        } else {
            let tok = self.peek();
            Err(EngineError::ParseError {
                message: format!("expected keyword {kw:?}, found {:?}", tok.kind),
                span: tok.span,
            })
        }
    }

    fn match_kind(&mut self, kind: &TokenKind) -> bool {
        if &self.peek().kind == kind {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_kind(&mut self, kind: &TokenKind) -> Result<Span> {
        if &self.peek().kind == kind {
            Ok(self.advance().span)
        } else {
            let tok = self.peek();
            Err(EngineError::ParseError {
                message: format!("expected {kind:?}, found {:?}", tok.kind),
                span: tok.span,
            })
        }
    }

    fn expect_ident(&mut self) -> Result<String> {
        match self.peek().kind.clone() {
            TokenKind::Ident(name) => {
                self.advance();
                Ok(name)
            }
            _ => {
                let tok = self.peek();
                Err(EngineError::ParseError {
                    message: format!("expected identifier, found {:?}", tok.kind),
                    span: tok.span,
                })
            }
        }
    }

    fn parse_statement(&mut self) -> Result<Statement> {
        if self.match_keyword(Keyword::Explain) {
            let mode = if self.match_keyword(Keyword::Analyze) {
                ExplainMode::Analyze
            } else if self.match_keyword(Keyword::Logical) {
                ExplainMode::Logical
            } else if self.match_keyword(Keyword::Physical) {
                ExplainMode::Physical
            } else {
                ExplainMode::Physical
            };
            let stmt = self.parse_select()?;
            Ok(Statement::Explain {
                mode,
                stmt: Box::new(stmt),
            })
        } else {
            Ok(Statement::Select(self.parse_select()?))
        }
    }

    fn parse_select(&mut self) -> Result<SelectStmt> {
        let start_span = self.peek().span;
        self.enter_depth(start_span)?;
        let res = self.parse_select_inner();
        self.leave_depth();
        res
    }

    fn parse_select_inner(&mut self) -> Result<SelectStmt> {
        let mut ctes = Vec::new();
        if self.match_keyword(Keyword::With) {
            loop {
                let name = self.expect_ident()?;
                self.expect_keyword(Keyword::As)?;
                self.expect_kind(&TokenKind::LParen)?;
                let query = self.parse_select()?;
                self.expect_kind(&TokenKind::RParen)?;
                ctes.push(Cte { name, query });
                if !self.match_kind(&TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect_keyword(Keyword::Select)?;
        let distinct = self.match_keyword(Keyword::Distinct);

        let mut projection = Vec::new();
        loop {
            projection.push(self.parse_select_item()?);
            if !self.match_kind(&TokenKind::Comma) {
                break;
            }
        }

        let mut from = Vec::new();
        if self.match_keyword(Keyword::From) {
            loop {
                from.push(self.parse_table_factor_with_joins()?);
                if !self.match_kind(&TokenKind::Comma) {
                    break;
                }
            }
        }

        let where_clause = if self.match_keyword(Keyword::Where) {
            Some(self.parse_expr(0)?)
        } else {
            None
        };

        let mut group_by = Vec::new();
        if self.match_keyword(Keyword::Group) {
            self.expect_keyword(Keyword::By)?;
            loop {
                group_by.push(self.parse_expr(0)?);
                if !self.match_kind(&TokenKind::Comma) {
                    break;
                }
            }
        }

        let having = if self.match_keyword(Keyword::Having) {
            Some(self.parse_expr(0)?)
        } else {
            None
        };

        let order_by = if self.match_keyword(Keyword::Order) {
            self.expect_keyword(Keyword::By)?;
            self.parse_order_by_items()?
        } else {
            Vec::new()
        };

        let limit = if self.match_keyword(Keyword::Limit) {
            Some(self.parse_usize_lit()?)
        } else {
            None
        };

        let offset = if self.match_keyword(Keyword::Offset) {
            Some(self.parse_usize_lit()?)
        } else {
            None
        };

        Ok(SelectStmt {
            ctes,
            distinct,
            projection,
            from,
            where_clause,
            group_by,
            having,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_order_by_items(&mut self) -> Result<Vec<OrderByItem>> {
        let mut order_by = Vec::new();
        loop {
            let expr = self.parse_expr(0)?;
            let asc = if self.match_keyword(Keyword::Desc) {
                false
            } else {
                self.match_keyword(Keyword::Asc);
                true
            };
            let nulls_first = if self.match_keyword(Keyword::Nulls) {
                if self.match_keyword(Keyword::First) {
                    Some(true)
                } else if self.match_keyword(Keyword::Last) {
                    Some(false)
                } else {
                    let tok = self.peek();
                    return Err(EngineError::ParseError {
                        message: "expected FIRST or LAST after NULLS".to_string(),
                        span: tok.span,
                    });
                }
            } else {
                None
            };
            order_by.push(OrderByItem {
                expr,
                asc,
                nulls_first,
            });
            if !self.match_kind(&TokenKind::Comma) {
                break;
            }
        }
        Ok(order_by)
    }

    fn parse_window_spec(&mut self) -> Result<WindowSpec> {
        self.expect_kind(&TokenKind::LParen)?;
        let mut partition_by = Vec::new();
        if self.match_keyword(Keyword::Partition) {
            self.expect_keyword(Keyword::By)?;
            loop {
                partition_by.push(self.parse_expr(0)?);
                if !self.match_kind(&TokenKind::Comma) {
                    break;
                }
            }
        }
        let order_by = if self.match_keyword(Keyword::Order) {
            self.expect_keyword(Keyword::By)?;
            self.parse_order_by_items()?
        } else {
            Vec::new()
        };
        self.expect_kind(&TokenKind::RParen)?;
        Ok(WindowSpec {
            partition_by,
            order_by,
        })
    }

    fn parse_usize_lit(&mut self) -> Result<usize> {
        let tok = self.advance();
        match tok.kind {
            TokenKind::Integer(s) => s.parse::<usize>().map_err(|_| EngineError::ParseError {
                message: format!("invalid non-negative integer '{s}'"),
                span: tok.span,
            }),
            _ => Err(EngineError::ParseError {
                message: format!("expected integer literal, found {:?}", tok.kind),
                span: tok.span,
            }),
        }
    }

    fn parse_select_item(&mut self) -> Result<SelectItem> {
        if self.match_kind(&TokenKind::Star) {
            return Ok(SelectItem::Wildcard);
        }
        if let TokenKind::Ident(table) = self.peek().kind.clone()
            && matches!(self.peek_offset(1).map(|t| &t.kind), Some(TokenKind::Dot))
            && matches!(self.peek_offset(2).map(|t| &t.kind), Some(TokenKind::Star))
        {
            self.advance();
            self.advance();
            self.advance();
            return Ok(SelectItem::QualifiedWildcard(table));
        }

        let expr = self.parse_expr(0)?;
        let alias = if self.match_keyword(Keyword::As) {
            Some(self.expect_ident()?)
        } else if let TokenKind::Ident(name) = self.peek().kind.clone() {
            self.advance();
            Some(name)
        } else {
            None
        };
        Ok(SelectItem::Expr { expr, alias })
    }

    fn parse_table_factor_with_joins(&mut self) -> Result<TableFactor> {
        let mut left = self.parse_table_atom()?;
        loop {
            let join_type = if self.match_keyword(Keyword::Cross) {
                self.expect_keyword(Keyword::Join)?;
                JoinType::Cross
            } else if self.match_keyword(Keyword::Inner) {
                self.expect_keyword(Keyword::Join)?;
                JoinType::Inner
            } else if self.match_keyword(Keyword::Left) {
                self.match_keyword(Keyword::Outer);
                self.expect_keyword(Keyword::Join)?;
                JoinType::Left
            } else if self.match_keyword(Keyword::Right) {
                self.match_keyword(Keyword::Outer);
                self.expect_keyword(Keyword::Join)?;
                JoinType::Right
            } else if self.match_keyword(Keyword::Join) {
                JoinType::Inner
            } else {
                break;
            };

            let right = self.parse_table_atom()?;
            let on = if join_type != JoinType::Cross && self.match_keyword(Keyword::On) {
                Some(self.parse_expr(0)?)
            } else {
                None
            };
            left = TableFactor::Join {
                left: Box::new(left),
                join_type,
                right: Box::new(right),
                on,
            };
        }
        Ok(left)
    }

    fn parse_table_atom(&mut self) -> Result<TableFactor> {
        if self.match_kind(&TokenKind::LParen) {
            let query = self.parse_select()?;
            self.expect_kind(&TokenKind::RParen)?;
            self.match_keyword(Keyword::As);
            let alias = self.expect_ident()?;
            return Ok(TableFactor::Subquery {
                query: Box::new(query),
                alias,
            });
        }

        let (name, is_file_path) = match self.peek().kind.clone() {
            TokenKind::Ident(n) => {
                self.advance();
                (n, false)
            }
            TokenKind::StringLit(p) => {
                self.advance();
                (p, true)
            }
            _ => {
                let tok = self.peek();
                return Err(EngineError::ParseError {
                    message: format!("expected table name or file path, found {:?}", tok.kind),
                    span: tok.span,
                });
            }
        };

        let alias = if self.match_keyword(Keyword::As) {
            Some(self.expect_ident()?)
        } else if let TokenKind::Ident(a) = self.peek().kind.clone() {
            self.advance();
            Some(a)
        } else {
            None
        };

        Ok(TableFactor::Table {
            name,
            alias,
            is_file_path,
        })
    }

    /// Pratt expression parser matching Section 4.2 precedence:
    /// OR(10) < AND(20) < NOT(30) < Cmp/IS/BETWEEN/IN/LIKE(40) < +-(50) < */%(60) < Unary(70)
    fn parse_expr(&mut self, min_bp: u8) -> Result<Expr> {
        let mut lhs = self.parse_prefix()?;

        loop {
            // Postfix / special comparisons at precedence 40
            if min_bp < 40 {
                if self.match_keyword(Keyword::Is) {
                    let negated = self.match_keyword(Keyword::Not);
                    self.expect_keyword(Keyword::Null)?;
                    lhs = Expr::IsNull {
                        expr: Box::new(lhs),
                        negated,
                    };
                    continue;
                }

                let negated = if self.is_keyword(Keyword::Not)
                    && matches!(
                        self.peek_offset(1).map(|t| &t.kind),
                        Some(TokenKind::Keyword(
                            Keyword::Between | Keyword::In | Keyword::Like
                        ))
                    )
                {
                    self.advance();
                    true
                } else {
                    false
                };

                if self.match_keyword(Keyword::Between) {
                    // Parse bounds with min_bp = 41 so `AND` and sibling comparison ops (=, <, ...)
                    // are NOT swallowed into `low` or `high`.
                    let low = self.parse_expr(41)?;
                    self.expect_keyword(Keyword::And)?;
                    let high = self.parse_expr(41)?;
                    lhs = Expr::Between {
                        expr: Box::new(lhs),
                        low: Box::new(low),
                        high: Box::new(high),
                        negated,
                    };
                    continue;
                }
                if self.match_keyword(Keyword::In) {
                    self.expect_kind(&TokenKind::LParen)?;
                    let mut list = Vec::new();
                    if !self.match_kind(&TokenKind::RParen) {
                        loop {
                            list.push(self.parse_expr(0)?);
                            if !self.match_kind(&TokenKind::Comma) {
                                break;
                            }
                        }
                        self.expect_kind(&TokenKind::RParen)?;
                    }
                    lhs = Expr::InList {
                        expr: Box::new(lhs),
                        list,
                        negated,
                    };
                    continue;
                }
                if self.match_keyword(Keyword::Like) {
                    let pattern = self.parse_expr(41)?;
                    lhs = Expr::Like {
                        expr: Box::new(lhs),
                        pattern: Box::new(pattern),
                        negated,
                    };
                    continue;
                }
            }

            let Some((op, l_bp, r_bp)) = self.infix_binding_power() else {
                break;
            };
            if l_bp < min_bp {
                break;
            }
            self.advance();
            let rhs = self.parse_expr(r_bp)?;
            lhs = Expr::BinaryOp {
                left: Box::new(lhs),
                op,
                right: Box::new(rhs),
            };
        }

        Ok(lhs)
    }

    fn infix_binding_power(&self) -> Option<(BinaryOp, u8, u8)> {
        match &self.peek().kind {
            TokenKind::Keyword(Keyword::Or) => Some((BinaryOp::Or, 10, 11)),
            TokenKind::Keyword(Keyword::And) => Some((BinaryOp::And, 20, 21)),
            TokenKind::Eq => Some((BinaryOp::Eq, 40, 41)),
            TokenKind::NotEq => Some((BinaryOp::NotEq, 40, 41)),
            TokenKind::Lt => Some((BinaryOp::Lt, 40, 41)),
            TokenKind::LtEq => Some((BinaryOp::LtEq, 40, 41)),
            TokenKind::Gt => Some((BinaryOp::Gt, 40, 41)),
            TokenKind::GtEq => Some((BinaryOp::GtEq, 40, 41)),
            TokenKind::Plus => Some((BinaryOp::Add, 50, 51)),
            TokenKind::Minus => Some((BinaryOp::Sub, 50, 51)),
            TokenKind::Concat => Some((BinaryOp::Concat, 50, 51)),
            TokenKind::Star => Some((BinaryOp::Mul, 60, 61)),
            TokenKind::Slash => Some((BinaryOp::Div, 60, 61)),
            TokenKind::Percent => Some((BinaryOp::Mod, 60, 61)),
            _ => None,
        }
    }

    fn parse_prefix(&mut self) -> Result<Expr> {
        let tok = self.peek().clone();
        self.enter_depth(tok.span)?;
        let res = self.parse_prefix_inner(tok);
        self.leave_depth();
        res
    }

    fn parse_prefix_inner(&mut self, tok: Token) -> Result<Expr> {
        match tok.kind {
            TokenKind::Keyword(Keyword::Not) => {
                self.advance();
                let expr = self.parse_expr(30)?;
                Ok(Expr::UnaryOp {
                    op: UnaryOp::Not,
                    expr: Box::new(expr),
                })
            }
            TokenKind::Minus => {
                self.advance();
                if let TokenKind::Integer(s) = &self.peek().kind
                    && s == "9223372036854775808"
                {
                    let _ = self.advance();
                    return Ok(Expr::IntegerLit("-9223372036854775808".to_string()));
                }
                let expr = self.parse_expr(70)?;
                Ok(Expr::UnaryOp {
                    op: UnaryOp::Neg,
                    expr: Box::new(expr),
                })
            }
            TokenKind::Plus => {
                self.advance();
                let expr = self.parse_expr(70)?;
                Ok(Expr::UnaryOp {
                    op: UnaryOp::Pos,
                    expr: Box::new(expr),
                })
            }
            TokenKind::LParen => {
                self.advance();
                let expr = self.parse_expr(0)?;
                self.expect_kind(&TokenKind::RParen)?;
                Ok(expr)
            }
            TokenKind::Integer(s) => {
                self.advance();
                Ok(Expr::IntegerLit(s))
            }
            TokenKind::Decimal(s) => {
                self.advance();
                Ok(Expr::DecimalLit(s))
            }
            TokenKind::Float(s) => {
                self.advance();
                Ok(Expr::FloatLit(s))
            }
            TokenKind::StringLit(s) => {
                self.advance();
                Ok(Expr::StringLit(s))
            }
            TokenKind::Keyword(Keyword::True) => {
                self.advance();
                Ok(Expr::BoolLit(true))
            }
            TokenKind::Keyword(Keyword::False) => {
                self.advance();
                Ok(Expr::BoolLit(false))
            }
            TokenKind::Keyword(Keyword::Null) => {
                self.advance();
                Ok(Expr::NullLit)
            }
            TokenKind::Keyword(Keyword::Date) => {
                self.advance();
                let s = self.expect_string_lit()?;
                Ok(Expr::DateLit(s))
            }
            TokenKind::Keyword(Keyword::Interval) => {
                self.advance();
                let value = self.expect_string_lit()?;
                let unit_tok = self.advance();
                let unit = match unit_tok.kind {
                    TokenKind::Keyword(Keyword::Day) => IntervalUnit::Day,
                    TokenKind::Keyword(Keyword::Month) => IntervalUnit::Month,
                    TokenKind::Keyword(Keyword::Year) => IntervalUnit::Year,
                    _ => {
                        return Err(EngineError::ParseError {
                            message: "expected DAY, MONTH, or YEAR after INTERVAL literal".to_string(),
                            span: unit_tok.span,
                        });
                    }
                };
                Ok(Expr::IntervalLit { value, unit })
            }
            TokenKind::Keyword(Keyword::Cast) => {
                self.advance();
                self.expect_kind(&TokenKind::LParen)?;
                let expr = self.parse_expr(0)?;
                self.expect_keyword(Keyword::As)?;
                let target_type = self.parse_sql_type()?;
                self.expect_kind(&TokenKind::RParen)?;
                Ok(Expr::Cast {
                    expr: Box::new(expr),
                    target_type,
                })
            }
            TokenKind::Keyword(Keyword::Case) => {
                self.advance();
                let mut when_then = Vec::new();
                while self.match_keyword(Keyword::When) {
                    let cond = self.parse_expr(0)?;
                    self.expect_keyword(Keyword::Then)?;
                    let val = self.parse_expr(0)?;
                    when_then.push((cond, val));
                }
                let else_expr = if self.match_keyword(Keyword::Else) {
                    Some(Box::new(self.parse_expr(0)?))
                } else {
                    None
                };
                self.expect_keyword(Keyword::End)?;
                Ok(Expr::Case {
                    when_then,
                    else_expr,
                })
            }
            TokenKind::Keyword(Keyword::Extract) => {
                self.advance();
                self.expect_kind(&TokenKind::LParen)?;
                let field_tok = self.advance();
                let fn_name = match field_tok.kind {
                    TokenKind::Keyword(Keyword::Year) => "EXTRACT_YEAR",
                    TokenKind::Keyword(Keyword::Month) => "EXTRACT_MONTH",
                    TokenKind::Keyword(Keyword::Day) => "EXTRACT_DAY",
                    _ => {
                        return Err(EngineError::ParseError {
                            message: "expected YEAR, MONTH, or DAY in EXTRACT(...)".to_string(),
                            span: field_tok.span,
                        });
                    }
                };
                self.expect_keyword(Keyword::From)?;
                let arg = self.parse_expr(0)?;
                self.expect_kind(&TokenKind::RParen)?;
                Ok(Expr::FunctionCall {
                    name: fn_name.to_string(),
                    args: vec![arg],
                    wildcard: false,
                    distinct: false,
                })
            }
            TokenKind::Ident(name) => {
                self.advance();
                if self.match_kind(&TokenKind::LParen) {
                    let mut wildcard = false;
                    let mut distinct = false;
                    let mut args = Vec::new();
                    if self.match_kind(&TokenKind::Star) {
                        wildcard = true;
                        self.expect_kind(&TokenKind::RParen)?;
                    } else if !self.match_kind(&TokenKind::RParen) {
                        distinct = self.match_keyword(Keyword::Distinct);
                        loop {
                            args.push(self.parse_expr(0)?);
                            if !self.match_kind(&TokenKind::Comma) {
                                break;
                            }
                        }
                        self.expect_kind(&TokenKind::RParen)?;
                    }
                    let upper = name.to_ascii_uppercase();
                    if self.match_keyword(Keyword::Over) {
                        if distinct {
                            return Err(EngineError::ParseError {
                                message: "DISTINCT is not supported in window functions".to_string(),
                                span: tok.span,
                            });
                        }
                        let over = self.parse_window_spec()?;
                        Ok(Expr::WindowCall {
                            name: upper,
                            args,
                            wildcard,
                            over,
                        })
                    } else {
                        Ok(Expr::FunctionCall {
                            name: upper,
                            args,
                            wildcard,
                            distinct,
                        })
                    }
                } else if self.match_kind(&TokenKind::Dot) {
                    let col = self.expect_ident()?;
                    Ok(Expr::QualifiedIdent {
                        table: name,
                        column: col,
                    })
                } else {
                    Ok(Expr::Ident(name))
                }
            }
            _ => Err(EngineError::ParseError {
                message: format!("expected expression, found {:?}", tok.kind),
                span: tok.span,
            }),
        }
    }

    fn expect_string_lit(&mut self) -> Result<String> {
        let tok = self.advance();
        match tok.kind {
            TokenKind::StringLit(s) => Ok(s),
            _ => Err(EngineError::ParseError {
                message: format!("expected string literal, found {:?}", tok.kind),
                span: tok.span,
            }),
        }
    }

    fn parse_sql_type(&mut self) -> Result<LogicalType> {
        let tok = self.advance();
        match tok.kind {
            TokenKind::Keyword(Keyword::Boolean) => Ok(LogicalType::Boolean),
            TokenKind::Keyword(Keyword::Int | Keyword::Integer) => Ok(LogicalType::Int32),
            TokenKind::Keyword(Keyword::BigInt) => Ok(LogicalType::Int64),
            TokenKind::Keyword(Keyword::Double | Keyword::Float) => Ok(LogicalType::Float64),
            TokenKind::Keyword(Keyword::Date) => Ok(LogicalType::Date32),
            TokenKind::Keyword(Keyword::Varchar | Keyword::Text) => Ok(LogicalType::Utf8),
            TokenKind::Keyword(Keyword::Decimal | Keyword::Numeric) => {
                if self.match_kind(&TokenKind::LParen) {
                    let p_span = self.peek().span;
                    let p_val = self.parse_usize_lit()?;
                    let s_span = self.peek().span;
                    let s_val = if self.match_kind(&TokenKind::Comma) {
                        self.parse_usize_lit()?
                    } else {
                        0
                    };
                    self.expect_kind(&TokenKind::RParen)?;
                    if p_val == 0 || p_val > 38 {
                        return Err(EngineError::ParseError {
                            message: format!(
                                "DECIMAL precision {p_val} out of range (expected 1..=38)"
                            ),
                            span: p_span,
                        });
                    }
                    if s_val > p_val {
                        return Err(EngineError::ParseError {
                            message: format!(
                                "DECIMAL scale {s_val} cannot exceed precision {p_val}"
                            ),
                            span: s_span,
                        });
                    }
                    let p = p_val as u8;
                    let s = s_val as u8;
                    if p <= 18 {
                        Ok(LogicalType::Decimal64 {
                            precision: p,
                            scale: s,
                        })
                    } else {
                        Ok(LogicalType::Decimal128 {
                            precision: p,
                            scale: s,
                        })
                    }
                } else {
                    Ok(LogicalType::Decimal64 {
                        precision: 18,
                        scale: 2,
                    })
                }
            }
            _ => Err(EngineError::ParseError {
                message: format!("expected SQL type name, found {:?}", tok.kind),
                span: tok.span,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pratt_precedence_and_between() {
        let stmt = parse_sql("SELECT a + b * c FROM t WHERE x BETWEEN 1 + 2 AND 10 AND y > 5").unwrap();
        let Statement::Select(s) = stmt else {
            panic!("expected select");
        };
        // a + (b * c)
        match &s.projection[0] {
            SelectItem::Expr {
                expr: Expr::BinaryOp { op: BinaryOp::Add, right, .. },
                ..
            } => assert!(matches!(
                right.as_ref(),
                Expr::BinaryOp { op: BinaryOp::Mul, .. }
            )),
            _ => panic!("wrong arithmetic precedence"),
        }
        // (x BETWEEN (1+2) AND 10) AND (y > 5)
        match &s.where_clause {
            Some(Expr::BinaryOp {
                left,
                op: BinaryOp::And,
                right,
            }) => {
                assert!(matches!(left.as_ref(), Expr::Between { .. }));
                assert!(matches!(
                    right.as_ref(),
                    Expr::BinaryOp { op: BinaryOp::Gt, .. }
                ));
            }
            _ => panic!("BETWEEN swallowed outer AND"),
        }
    }

    #[test]
    fn test_parse_tpch_q1_q3_q6() {
        let q1 = "
            SELECT
                l_returnflag, l_linestatus,
                SUM(l_quantity) AS sum_qty,
                SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
                AVG(l_discount) AS avg_disc,
                COUNT(*) AS count_order
            FROM lineitem
            WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
            GROUP BY l_returnflag, l_linestatus
            ORDER BY l_returnflag, l_linestatus;
        ";
        assert!(parse_sql(q1).is_ok());

        let q3 = "
            SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority
            FROM customer, orders, lineitem
            WHERE c_mktsegment = 'BUILDING'
              AND c_custkey = o_custkey
              AND l_orderkey = o_orderkey
              AND o_orderdate < DATE '1995-03-15'
              AND l_shipdate > DATE '1995-03-15'
            GROUP BY l_orderkey, o_orderdate, o_shippriority
            ORDER BY revenue DESC, o_orderdate
            LIMIT 10;
        ";
        assert!(parse_sql(q3).is_ok());

        let q6 = "
            SELECT SUM(l_extendedprice * l_discount) AS revenue
            FROM lineitem
            WHERE l_shipdate >= DATE '1994-01-01'
              AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
              AND l_discount BETWEEN 0.05 AND 0.07
              AND l_quantity < 24;
        ";
        assert!(parse_sql(q6).is_ok());
    }

    #[test]
    fn test_parse_explain_analyze() {
        let stmt = parse_sql("EXPLAIN ANALYZE SELECT * FROM 'data.parquet' LIMIT 5").unwrap();
        assert!(matches!(
            stmt,
            Statement::Explain {
                mode: ExplainMode::Analyze,
                ..
            }
        ));
    }
}
