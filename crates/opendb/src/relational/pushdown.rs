//! Conservative predicate pushdown: only same-type native comparisons, and only
//! conjuncts over a single base source. The complete SQL WHERE is still checked.
use super::*;
use crate::{Compare, Filter, Operand};
impl Engine<'_> {
    pub(super) fn source_filter(&self, s: &ast::Select) -> Option<(String, Filter)> {
        let table = s.from.first()?;
        // A correlated JSON expansion is a pure per-base-row cross join. Push
        // only independently bound base conjuncts; joined columns remain checked
        // by the complete WHERE after expansion.
        for extra in s.from.iter().skip(1) {
            if !extra.joins.is_empty() {
                return None;
            }
            match &extra.relation {
                ast::TableFactor::Table {
                    name,
                    args: Some(_),
                    ..
                } if object(name).ok().as_deref() == Some("json_each") => {}
                _ => return None,
            }
        }
        if !table.joins.is_empty() {
            return None;
        }
        let ast::TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = &table.relation
        else {
            return None;
        };
        let name = object(name).ok()?;
        if self.ctes.contains_key(&name) {
            return None;
        }
        let schema = &self.db.active_catalog().table(&name).ok()?.schema;
        let qualifier = alias
            .as_ref()
            .map(|a| ident(&a.name))
            .unwrap_or_else(|| name.clone());
        let external = |e: &ast::Expr| -> Option<Value> {
            let names = match e {
                ast::Expr::Identifier(i) if !schema.columns.iter().any(|c| c.name == ident(i)) => {
                    vec![ident(i)]
                }
                ast::Expr::CompoundIdentifier(ids)
                    if ids.len() == 2 && ident(&ids[0]) != qualifier =>
                {
                    ids.iter().map(ident).collect()
                }
                _ => return None,
            };
            for outer in self.outer.iter().rev() {
                match self.lookup(&names, outer) {
                    Ok(v) => return Some(v),
                    Err(Error::Invalid(m)) if m.starts_with("unknown SQL column") => {}
                    _ => return None,
                }
            }
            None
        };
        let filter = self.predicate_filter(s.selection.as_ref()?, schema, &qualifier, &external)?;
        Some((name, filter))
    }
    pub(super) fn predicate_filter(
        &self,
        selection: &ast::Expr,
        schema: &crate::Schema,
        qualifier: &str,
        external: &dyn Fn(&ast::Expr) -> Option<Value>,
    ) -> Option<Filter> {
        fn literal(
            e: &ast::Expr,
            parameters: &[Value],
            external: &dyn Fn(&ast::Expr) -> Option<Value>,
        ) -> Option<Value> {
            match e {
                ast::Expr::Nested(e) => literal(e, parameters, external),
                ast::Expr::Value(v) => match &v.value {
                    ast::Value::Null => Some(Value::Null),
                    ast::Value::Boolean(b) => Some(Value::Boolean(*b)),
                    ast::Value::SingleQuotedString(s) => Some(Value::Text(s.clone())),
                    ast::Value::Number(n, false) => {
                        if n.contains(['.', 'e', 'E']) {
                            n.parse::<f64>()
                                .ok()
                                .filter(|f| f.is_finite())
                                .map(Value::Float)
                        } else {
                            n.parse().ok().map(Value::Integer)
                        }
                    }
                    ast::Value::Placeholder(p) => p
                        .strip_prefix(":opendb_parameter_")
                        .and_then(|n| n.parse::<usize>().ok())
                        .and_then(|n| parameters.get(n))
                        .cloned(),
                    _ => None,
                },
                ast::Expr::UnaryOp {
                    op: ast::UnaryOperator::Minus,
                    expr,
                } => match literal(expr, parameters, external)? {
                    Value::Integer(i) => i.checked_neg().map(Value::Integer),
                    Value::Float(f) => Some(Value::Float(-f)),
                    _ => None,
                },
                _ => external(e),
            }
        }
        fn bind(
            e: &ast::Expr,
            schema: &crate::Schema,
            qualifier: &str,
            parameters: &[Value],
            external: &dyn Fn(&ast::Expr) -> Option<Value>,
            depth: usize,
        ) -> Option<Filter> {
            use ast::{BinaryOperator as B, Expr as E};
            // Leave room under the native predicate depth limit for a balanced IN list.
            if depth >= 54 {
                return None;
            }
            if let E::Nested(e) = e {
                return bind(e, schema, qualifier, parameters, external, depth + 1);
            }
            if let E::BinaryOp {
                left,
                op: B::And,
                right,
            } = e
            {
                return match (
                    bind(left, schema, qualifier, parameters, external, depth + 1),
                    bind(right, schema, qualifier, parameters, external, depth + 1),
                ) {
                    (Some(a), Some(b)) => Some(Filter::And(Box::new(a), Box::new(b))),
                    (a, b) => a.or(b),
                };
            }
            let column = |e: &ast::Expr| match e {
                E::Identifier(i) => Some(ident(i)),
                E::CompoundIdentifier(ids) if ids.len() == 2 && ident(&ids[0]) == qualifier => {
                    Some(ident(&ids[1]))
                }
                _ => None,
            };
            // Preserve NULLs and SQL three-valued logic; mixed types require relational evaluation.
            if let E::In {
                expr,
                target: ast::InTarget::List(list),
                negated,
                global: false,
            } = e
            {
                if list.is_empty() || list.len() > 256 {
                    return None;
                }
                let name = column(expr)?;
                let c = schema.columns.iter().find(|c| c.name == name)?;
                fn membership(
                    items: &[ast::Expr],
                    bind_item: &impl Fn(&ast::Expr) -> Option<Filter>,
                    negated: bool,
                ) -> Option<Filter> {
                    if let [item] = items {
                        return bind_item(item);
                    }
                    let (left, right) = items.split_at(items.len() / 2);
                    let left = Box::new(membership(left, bind_item, negated)?);
                    let right = Box::new(membership(right, bind_item, negated)?);
                    Some(if negated {
                        Filter::And(left, right)
                    } else {
                        Filter::Or(left, right)
                    })
                }
                return membership(
                    list,
                    &|item| {
                        let value = literal(item, parameters, external)?;
                        if value != Value::Null && value.data_type() != Some(c.data_type) {
                            return None;
                        }
                        Some(Filter::Compare {
                            column: name.clone(),
                            op: if *negated {
                                Compare::NotEq
                            } else {
                                Compare::Eq
                            },
                            value: Operand::Literal(value),
                        })
                    },
                    *negated,
                );
            }
            if let E::Between {
                expr,
                negated: false,
                low,
                high,
            } = e
            {
                let name = column(expr)?;
                let c = schema.columns.iter().find(|c| c.name == name)?;
                let bound = |op, expr| {
                    let value = literal(expr, parameters, external)?;
                    (value.data_type() == Some(c.data_type)).then(|| {
                        Box::new(Filter::Compare {
                            column: name.clone(),
                            op,
                            value: Operand::Literal(value),
                        })
                    })
                };
                return Some(Filter::And(
                    bound(Compare::GtEq, low)?,
                    bound(Compare::LtEq, high)?,
                ));
            }
            let E::BinaryOp { left, op, right } = e else {
                return None;
            };
            let (name, value, reverse) = if let Some(name) = column(left) {
                (name, literal(right, parameters, external)?, false)
            } else {
                (column(right)?, literal(left, parameters, external)?, true)
            };
            let c = schema.columns.iter().find(|c| c.name == name)?;
            if value != Value::Null && value.data_type() != Some(c.data_type) {
                return None;
            }
            let op = match (op, reverse) {
                (B::Eq, _) => Compare::Eq,
                (B::NotEq, _) => Compare::NotEq,
                (B::Lt, false) | (B::Gt, true) => Compare::Lt,
                (B::LtEq, false) | (B::GtEq, true) => Compare::LtEq,
                (B::Gt, false) | (B::Lt, true) => Compare::Gt,
                (B::GtEq, false) | (B::LtEq, true) => Compare::GtEq,
                _ => return None,
            };
            Some(Filter::Compare {
                column: name,
                op,
                value: Operand::Literal(value),
            })
        }
        bind(selection, schema, qualifier, self.parameters, external, 0)
    }
}
