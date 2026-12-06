use super::*;
use chrono::{Datelike, TimeZone, Timelike};
use std::{cmp::Ordering as Cmp, collections::HashSet};

pub(super) fn truth(v: &Value) -> Result<Option<bool>> {
    Ok(match v {
        Value::Null => None,
        Value::Boolean(b) => Some(*b),
        Value::Integer(i) => Some(*i != 0),
        Value::Float(f) if f.is_finite() => Some(*f != 0.0),
        _ => {
            return Err(Error::Invalid(
                "SQL predicate requires a boolean or numeric value".into(),
            ));
        }
    })
}
fn boolean(v: Option<bool>) -> Value {
    v.map_or(Value::Null, Value::Boolean)
}
pub(crate) fn text(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::Integer(i) => i.to_string(),
        Value::Boolean(b) => if *b { "1" } else { "0" }.into(),
        Value::Float(f) => f.to_string(),
        Value::Text(s) => s.clone(),
        Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
    }
}
pub(crate) fn compare(a: &Value, b: &Value) -> Result<Cmp> {
    Ok(match (a, b) {
        (Value::Null, Value::Null) => Cmp::Equal,
        (Value::Null, _) => Cmp::Less,
        (_, Value::Null) => Cmp::Greater,
        (Value::Integer(a), Value::Integer(b)) => a.cmp(b),
        (Value::Float(a), Value::Float(b)) => a
            .partial_cmp(b)
            .ok_or_else(|| Error::Invalid("nonfinite SQL comparison".into()))?,
        (Value::Integer(a), Value::Float(b)) => compare_integer_float(*a, *b)?,
        (Value::Float(a), Value::Integer(b)) => compare_integer_float(*b, *a)?.reverse(),
        (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),
        (Value::Boolean(a), Value::Integer(b)) => i64::from(*a).cmp(b),
        (Value::Integer(a), Value::Boolean(b)) => a.cmp(&i64::from(*b)),
        (Value::Text(a), Value::Text(b)) => a.cmp(b),
        (Value::Blob(a), Value::Blob(b)) => a.cmp(b),
        _ => return Err(Error::Invalid("incompatible SQL comparison types".into())),
    })
}
pub(super) fn value_bytes(values: &[Value]) -> usize {
    values.iter().fold(
        values.len().saturating_mul(std::mem::size_of::<Value>()),
        |n, v| {
            n.saturating_add(match v {
                Value::Text(s) => s.len(),
                Value::Blob(b) => b.len(),
                _ => 0,
            })
        },
    )
}
fn compare_integer_float(i: i64, f: f64) -> Result<Cmp> {
    if !f.is_finite() {
        return Err(Error::Invalid("nonfinite SQL comparison".into()));
    }
    if f >= 9223372036854775808.0 {
        return Ok(Cmp::Less);
    }
    if f < -9223372036854775808.0 {
        return Ok(Cmp::Greater);
    }
    let truncated = f as i64;
    Ok(match i.cmp(&truncated) {
        Cmp::Equal => (i as f64).partial_cmp(&f).expect("finite float"),
        other => other,
    })
}
pub(super) fn key(values: &[Value]) -> Result<Vec<u8>> {
    let values = values
        .iter()
        .map(|v| match v {
            Value::Boolean(b) => Value::Integer(i64::from(*b)),
            Value::Float(f)
                if f.is_finite()
                    && *f >= -9223372036854775808.0
                    && *f < 9223372036854775808.0
                    && f.fract() == 0.0 =>
            {
                Value::Integer(*f as i64)
            }
            _ => v.clone(),
        })
        .collect::<Vec<_>>();
    crate::encode_record(&values)
}
pub(super) fn function_args_opt(
    f: &ast::Function,
) -> Result<(&[ast::FunctionArg], bool, &[ast::FunctionArgumentClause])> {
    if f.uses_odbc_syntax || !matches!(f.parameters, ast::FunctionArguments::None) {
        return unsupported("function modifier");
    }
    match &f.args {
        ast::FunctionArguments::List(args) => Ok((
            &args.args,
            matches!(
                args.duplicate_treatment,
                Some(ast::DuplicateTreatment::Distinct)
            ),
            &args.clauses,
        )),
        ast::FunctionArguments::None => Ok((&[], false, &[])),
        _ => unsupported("function arguments"),
    }
}
pub(super) fn function_args_raw(
    f: &ast::Function,
) -> Result<(&[ast::FunctionArg], bool, &[ast::FunctionArgumentClause])> {
    if f.uses_odbc_syntax || !matches!(f.parameters, ast::FunctionArguments::None) {
        return unsupported("function modifier");
    }
    let ast::FunctionArguments::List(args) = &f.args else {
        return unsupported("function arguments");
    };
    Ok((
        &args.args,
        matches!(
            args.duplicate_treatment,
            Some(ast::DuplicateTreatment::Distinct)
        ),
        &args.clauses,
    ))
}
pub(super) fn function_args(f: &ast::Function) -> Result<(&[ast::FunctionArg], bool)> {
    if !f.within_group.is_empty() || f.null_treatment.is_some() {
        return unsupported("function modifier");
    }
    let (args, distinct, clauses) = function_args_raw(f)?;
    if !clauses.is_empty() {
        return unsupported("function argument clauses");
    }
    Ok((args, distinct))
}
pub(super) fn arg_expr(a: &ast::FunctionArg) -> Result<&ast::Expr> {
    match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Ok(e),
        _ => unsupported("non-expression function argument"),
    }
}
pub(super) enum ParsedFnArg<'a> {
    Positional(&'a ast::Expr),
    Named(String, &'a ast::Expr),
}
pub(super) fn parse_fn_arg(arg: &ast::FunctionArg) -> Result<ParsedFnArg<'_>> {
    match arg {
        ast::FunctionArg::Named {
            name,
            arg: ast::FunctionArgExpr::Expr(e),
            ..
        } => Ok(ParsedFnArg::Named(ident(name), e)),
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Eq | ast::BinaryOperator::Assignment,
            right,
        })) if matches!(left.as_ref(), ast::Expr::Identifier(_)) => {
            let ast::Expr::Identifier(name) = left.as_ref() else {
                unreachable!();
            };
            Ok(ParsedFnArg::Named(ident(name), right.as_ref()))
        }
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Ok(ParsedFnArg::Positional(e)),
        _ => unsupported("function argument"),
    }
}
pub(super) fn numeric(v: &Value) -> Result<f64> {
    match v {
        Value::Integer(i) => Ok(*i as f64),
        Value::Float(f) if f.is_finite() => Ok(*f),
        _ => Err(Error::Invalid("numeric SQL operand required".into())),
    }
}
fn arithmetic(a: Value, op: &ast::BinaryOperator, b: Value) -> Result<Value> {
    use ast::BinaryOperator as B;
    if a == Value::Null || b == Value::Null {
        return Ok(Value::Null);
    }
    if matches!(op, B::StringConcat) {
        return Ok(Value::Text(text(&a) + &text(&b)));
    }
    if let (Value::Integer(a), Value::Integer(b)) = (&a, &b) {
        if matches!(op, B::Divide | B::Modulo) && *b == 0 {
            return Ok(Value::Null);
        }
        let v = match op {
            B::Plus => a.checked_add(*b),
            B::Minus => a.checked_sub(*b),
            B::Multiply => a.checked_mul(*b),
            B::Divide => a.checked_div(*b),
            B::Modulo => a.checked_rem(*b),
            _ => return unsupported("arithmetic operator"),
        };
        return v
            .map(Value::Integer)
            .ok_or_else(|| Error::Invalid("integer arithmetic overflow".into()));
    }
    let (a, b) = (numeric(&a)?, numeric(&b)?);
    if matches!(op, B::Divide | B::Modulo) && b == 0.0 {
        return Ok(Value::Null);
    }
    let v = match op {
        B::Plus => a + b,
        B::Minus => a - b,
        B::Multiply => a * b,
        B::Divide => a / b,
        B::Modulo => a % b,
        _ => return unsupported("arithmetic operator"),
    };
    if !v.is_finite() {
        return Err(Error::Invalid("floating arithmetic overflow".into()));
    }
    Ok(Value::Float(v))
}
pub(super) fn aggregate_name(name: &str) -> bool {
    matches!(
        name,
        "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
            | "json_group_array"
            | "group_concat"
            | "string_agg"
            | "median"
            | "percentile_cont"
            | "percentile_disc"
            | "quantile_cont"
            | "quantile_disc"
            | "quantile"
            | "stddev"
            | "stddev_samp"
            | "stddev_pop"
            | "variance"
            | "var_samp"
            | "var_pop"
            | "bool_and"
            | "every"
            | "bool_or"
            | "any_value"
            | "first"
            | "last"
            | "arg_min"
            | "min_by"
            | "arg_max"
            | "max_by"
            | "approx_count_distinct"
            | "list"
            | "array_agg"
    )
}
pub(super) fn has_aggregate(expr: &ast::Expr) -> bool {
    use ast::Expr as E;
    match expr {
        E::Function(f) => {
            if f.over.is_none()
                && (object(&f.name).is_ok_and(|n| {
                    aggregate_name(&n)
                        && !(matches!(n.as_str(), "min" | "max")
                            && function_args_opt(f).is_ok_and(|(a, _, _)| a.len() > 1))
                }) || f.filter.as_ref().is_some_and(|e| has_aggregate(e)))
            {
                return true;
            }
            if function_args_opt(f)
                .is_ok_and(|(a, _, _)| a.iter().any(|a| arg_expr(a).is_ok_and(has_aggregate)))
                || f.filter.as_ref().is_some_and(|e| has_aggregate(e))
                || f.within_group.iter().any(|o| has_aggregate(&o.expr))
            {
                return true;
            }
            if let Some(ast::WindowType::WindowSpec(spec)) = &f.over {
                return spec.partition_by.iter().any(has_aggregate)
                    || spec.order_by.iter().any(|o| has_aggregate(&o.expr));
            }
            false
        }
        E::Nested(e)
        | E::UnaryOp { expr: e, .. }
        | E::Cast { expr: e, .. }
        | E::IsNull(e)
        | E::IsNotNull(e)
        | E::Extract { expr: e, .. }
        | E::Ceil { expr: e, .. }
        | E::Floor { expr: e, .. } => has_aggregate(e),
        E::BinaryOp { left, right, .. } => has_aggregate(left) || has_aggregate(right),
        E::RLike { expr, pattern, .. } => has_aggregate(expr) || has_aggregate(pattern),
        E::Position { expr, r#in } => has_aggregate(expr) || has_aggregate(r#in),
        E::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            has_aggregate(expr)
                || trim_what.as_ref().is_some_and(|e| has_aggregate(e))
                || trim_characters
                    .as_ref()
                    .is_some_and(|v| v.iter().any(has_aggregate))
        }
        E::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            has_aggregate(expr)
                || substring_from.as_ref().is_some_and(|e| has_aggregate(e))
                || substring_for.as_ref().is_some_and(|e| has_aggregate(e))
        }
        E::Between {
            expr, low, high, ..
        } => has_aggregate(expr) || has_aggregate(low) || has_aggregate(high),
        E::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_ref().is_some_and(|e| has_aggregate(e))
                || conditions
                    .iter()
                    .any(|c| has_aggregate(&c.condition) || has_aggregate(&c.result))
                || else_result.as_ref().is_some_and(|e| has_aggregate(e))
        }
        _ => false,
    }
}
impl Engine<'_> {
    fn field_matches(f: &Field, names: &[String]) -> bool {
        match names {
            [name] => f.name == *name,
            [table, name] | [_, table, name] => {
                f.name == *name && f.qualifier.as_ref() == Some(table)
            }
            _ => false,
        }
    }

    pub(super) fn lookup(&self, names: &[String], ctx: &Eval) -> Result<Value> {
        let mut found = None;
        for (i, f) in ctx.fields.iter().enumerate() {
            if Self::field_matches(f, names) {
                if found.is_some() {
                    return Err(Error::Invalid("ambiguous SQL column".into()));
                }
                found = Some(ctx.row.values[i].clone());
            }
        }
        if let Some(v) = found {
            return Ok(v);
        }
        if let [name] = names
            && let Some(v) = ctx.aliases.get(name)
        {
            return Ok(v.clone());
        }
        Err(Error::Invalid(format!(
            "unknown SQL column {}",
            names.join(".")
        )))
    }
    /// Bind every branch before row execution, including queries with no rows.
    pub(super) fn validate_expr(
        &self,
        e: &ast::Expr,
        fields: &[Field],
        aliases: &[String],
    ) -> Result<()> {
        use ast::Expr as E;
        let child = |e: &ast::Expr| self.validate_expr(e, fields, aliases);
        match e {
            E::Identifier(i) => self.validate_name(&[ident(i)], fields, aliases),
            E::CompoundIdentifier(ids) => {
                self.validate_name(&ids.iter().map(ident).collect::<Vec<_>>(), fields, aliases)
            }
            E::Value(_) => Ok(()),
            E::UnaryOp { op, expr } => {
                if !matches!(
                    op,
                    ast::UnaryOperator::Not | ast::UnaryOperator::Plus | ast::UnaryOperator::Minus
                ) {
                    return unsupported("unary operator");
                }
                child(expr)
            }
            E::Nested(e) | E::IsNull(e) | E::IsNotNull(e) => child(e),
            E::Cast {
                expr,
                kind:
                    ast::CastKind::Cast
                    | ast::CastKind::DoubleColon
                    | ast::CastKind::TryCast
                    | ast::CastKind::SafeCast,
                format: None,
                ..
            } => child(expr),
            E::BinaryOp { left, right, op } => {
                if !matches!(
                    op,
                    ast::BinaryOperator::Plus
                        | ast::BinaryOperator::Minus
                        | ast::BinaryOperator::Multiply
                        | ast::BinaryOperator::Divide
                        | ast::BinaryOperator::Modulo
                        | ast::BinaryOperator::StringConcat
                        | ast::BinaryOperator::Glob
                        | ast::BinaryOperator::And
                        | ast::BinaryOperator::Or
                        | ast::BinaryOperator::Eq
                        | ast::BinaryOperator::NotEq
                        | ast::BinaryOperator::Lt
                        | ast::BinaryOperator::LtEq
                        | ast::BinaryOperator::Gt
                        | ast::BinaryOperator::GtEq
                        | ast::BinaryOperator::Arrow
                        | ast::BinaryOperator::LongArrow
                        | ast::BinaryOperator::Regexp
                        | ast::BinaryOperator::PGRegexMatch
                        | ast::BinaryOperator::PGRegexIMatch
                        | ast::BinaryOperator::PGRegexNotMatch
                        | ast::BinaryOperator::PGRegexNotIMatch
                ) {
                    return unsupported("binary operator");
                }
                child(left)?;
                child(right)
            }
            E::RLike { expr, pattern, .. } => {
                child(expr)?;
                child(pattern)
            }
            E::Extract { expr, .. } => child(expr),
            E::Interval(i) => child(&i.value),
            E::Position { expr, r#in } => {
                child(expr)?;
                child(r#in)
            }
            E::Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => {
                child(expr)?;
                if let Some(w) = trim_what {
                    child(w)?;
                }
                if let Some(cs) = trim_characters {
                    for c in cs {
                        child(c)?;
                    }
                }
                Ok(())
            }
            E::Ceil { expr, field } | E::Floor { expr, field } => {
                match field {
                    ast::CeilFloorKind::DateTimeField(ast::DateTimeField::NoDateTime)
                    | ast::CeilFloorKind::Scale(_) => {}
                    _ => return unsupported("CEIL/FLOOR field"),
                }
                child(expr)
            }
            E::Between {
                expr, low, high, ..
            } => {
                child(expr)?;
                child(low)?;
                child(high)
            }
            E::In {
                expr,
                target,
                global: false,
                ..
            } => {
                child(expr)?;
                match target {
                    ast::InTarget::List(list) => {
                        for e in list {
                            child(e)?;
                        }
                    }
                    ast::InTarget::Subquery(_) => {}
                    _ => return unsupported("IN target"),
                }
                Ok(())
            }
            E::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(e) = operand {
                    child(e)?;
                }
                for c in conditions {
                    child(&c.condition)?;
                    child(&c.result)?;
                }
                if let Some(e) = else_result {
                    child(e)?;
                }
                Ok(())
            }
            E::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                child(expr)?;
                if let Some(e) = substring_from {
                    child(e)?;
                }
                if let Some(e) = substring_for {
                    child(e)?;
                }
                Ok(())
            }
            E::Like {
                expr,
                pattern,
                escape_char,
                any: false,
                ..
            }
            | E::ILike {
                expr,
                pattern,
                escape_char,
                any: false,
                ..
            } => {
                child(expr)?;
                child(pattern)?;
                if let Some(e) = escape_char {
                    child(e)?;
                }
                Ok(())
            }
            E::Function(f) => {
                if f.over.is_some() {
                    return self.validate_window_function(f, fields, aliases);
                }
                let name = object(&f.name)?;
                let niladic = matches!(
                    name.as_str(),
                    "current_date"
                        | "current_time"
                        | "current_timestamp"
                        | "localtime"
                        | "localtimestamp"
                        | "now"
                        | "pi"
                        | "random"
                );
                if matches!(f.args, ast::FunctionArguments::None) && !niladic {
                    return unsupported("function arguments");
                }
                let (args, distinct, clauses) = function_args_opt(f)?;
                let n = args.len();
                let aggregate =
                    aggregate_name(&name) && !(matches!(name.as_str(), "min" | "max") && n >= 2);
                if f.null_treatment.is_some() {
                    return unsupported("function modifier");
                }
                if !f.within_group.is_empty()
                    && (!matches!(name.as_str(), "percentile_cont" | "percentile_disc")
                        || f.within_group.len() != 1)
                {
                    return unsupported("WITHIN GROUP modifier");
                }
                for clause in clauses {
                    match clause {
                        ast::FunctionArgumentClause::OrderBy(obs)
                            if matches!(
                                name.as_str(),
                                "string_agg"
                                    | "group_concat"
                                    | "list"
                                    | "array_agg"
                                    | "json_group_array"
                            ) =>
                        {
                            for ob in obs {
                                if ob.with_fill.is_some()
                                    || matches!(ob.options.sort, Some(ast::OrderBySort::Using(_)))
                                {
                                    return unsupported("ORDER BY inside aggregate");
                                }
                                child(&ob.expr)?;
                            }
                        }
                        _ => return unsupported("function argument clauses"),
                    }
                }
                let valid = match name.as_str() {
                    "count"
                    | "sum"
                    | "avg"
                    | "json_group_array"
                    | "median"
                    | "stddev"
                    | "stddev_samp"
                    | "stddev_pop"
                    | "variance"
                    | "var_samp"
                    | "var_pop"
                    | "bool_and"
                    | "every"
                    | "bool_or"
                    | "any_value"
                    | "first"
                    | "last"
                    | "approx_count_distinct"
                    | "list"
                    | "array_agg" => n == 1,
                    "percentile_cont" | "percentile_disc" => n == 1 && f.within_group.len() == 1,
                    "group_concat" | "quantile" => n == 1 || n == 2,
                    "string_agg" | "arg_min" | "min_by" | "arg_max" | "max_by"
                    | "quantile_cont" | "quantile_disc" => n == 2,
                    "min" | "max" => n >= 1,
                    "coalesce" => n >= 2,
                    "if" | "iif" => n == 3,
                    "ifnull"
                    | "nullif"
                    | "json_extract"
                    | "json_type"
                    | "plost_local_hour"
                    | "plost_local_day_hour" => n == 2,
                    "substr" | "substring" => n == 2 || n == 3,
                    "length" | "lower" | "upper" | "abs" | "floor" | "ceil" | "ceiling"
                    | "json_valid" => n == 1,
                    "trim" => n == 1 || n == 2,
                    "round" => n == 1 || n == 2,
                    "strftime" => n == 2 || n == 3,
                    "strptime" => n == 2,
                    "unix_timestamp" => n == 0 || n == 1,
                    "from_unixtime" => n == 1 || n == 2,
                    // Step 4 Date/Time
                    "current_date" | "current_time" | "current_timestamp" | "localtime"
                    | "localtimestamp" | "now" | "pi" | "random" => n == 0,
                    "date" | "time" | "datetime" | "to_timestamp" | "epoch" | "unixepoch" => n == 1,
                    "date_trunc" | "date_part" | "date_add" | "date_sub" => n == 2,
                    "date_diff" | "datediff" => n == 3,
                    // Step 4 Regex
                    "regexp_matches" | "regexp_full_match" => n == 2 || n == 3,
                    "regexp_extract" => n == 2 || n == 3 || n == 4,
                    "regexp_replace" => n == 3 || n == 4,
                    // Step 4 String
                    "concat" | "greatest" | "least" | "json_array" | "printf" | "format" => n >= 1,
                    "concat_ws" => n >= 2,
                    "json_object" => n.is_multiple_of(2),
                    "json_array_length" | "json_keys" => n == 1 || n == 2,
                    "to_json" => n == 1,
                    "split_part" | "replace" | "translate" => n == 3,
                    "reverse" | "char_length" | "character_length" | "octet_length"
                    | "bit_length" | "ascii" | "chr" | "hex" | "unhex" | "initcap" => n == 1,
                    "btrim" | "lpad" | "rpad" => n == 2 || n == 3,
                    "ltrim" | "rtrim" => n == 1 || n == 2,
                    "repeat" | "left" | "right" | "starts_with" | "prefix" | "ends_with"
                    | "suffix" | "contains" | "strpos" | "instr" | "position" => n == 2,
                    // Step 4 Math
                    "sqrt" | "cbrt" | "exp" | "ln" | "log10" | "log2" | "sin" | "cos" | "tan"
                    | "asin" | "acos" | "atan" | "sign" | "degrees" | "radians" | "isnan"
                    | "isinf" | "isfinite" => n == 1,
                    "log" | "trunc" => n == 1 || n == 2,
                    "power" | "pow" | "atan2" | "mod" => n == 2,
                    _ => return unsupported("function"),
                };
                if !valid {
                    return Err(Error::Invalid("SQL function argument count".into()));
                }
                if (distinct || f.filter.is_some()) && !aggregate {
                    return unsupported("scalar function modifier");
                }
                for arg in args {
                    if aggregate && arg_expr(arg).is_ok_and(has_aggregate) {
                        return Err(Error::Invalid("nested SQL aggregate".into()));
                    }
                    match arg {
                        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard)
                            if name == "count" && !distinct => {}
                        _ => child(arg_expr(arg)?)?,
                    }
                }
                for ob in &f.within_group {
                    if ob.with_fill.is_some()
                        || matches!(ob.options.sort, Some(ast::OrderBySort::Using(_)))
                    {
                        return unsupported("ORDER BY in WITHIN GROUP");
                    }
                    if aggregate && has_aggregate(&ob.expr) {
                        return Err(Error::Invalid("nested SQL aggregate".into()));
                    }
                    child(&ob.expr)?;
                }
                if let Some(e) = &f.filter {
                    child(e)?;
                }
                Ok(())
            }
            E::Subquery(_) | E::Exists { .. } => Ok(()),
            _ => unsupported("expression"),
        }
    }
    fn validate_name(&self, names: &[String], fields: &[Field], aliases: &[String]) -> Result<()> {
        let matches = |f: &&Field| Self::field_matches(f, names);
        let n = fields.iter().filter(matches).count();
        if n > 1 {
            return Err(Error::Invalid("ambiguous SQL column".into()));
        }
        if n == 1 || matches!(names,[name] if aliases.contains(name)) {
            return Ok(());
        }
        for outer in self.outer.iter().rev() {
            let n = outer.fields.iter().filter(matches).count();
            if n > 1 {
                return Err(Error::Invalid("ambiguous SQL column".into()));
            }
            if n == 1 {
                return Ok(());
            }
        }
        Err(Error::Invalid(format!(
            "unknown SQL column {}",
            names.join(".")
        )))
    }
    pub(super) fn eval(&mut self, e: &ast::Expr, ctx: &Eval) -> Result<Value> {
        self.budget.step()?;
        if self.depth > 256 {
            return Err(Error::Invalid("SQL evaluation nesting limit".into()));
        }
        self.depth += 1;
        let result = self.eval_inner(e, ctx);
        self.depth -= 1;
        result
    }
    fn eval_inner(&mut self, e: &ast::Expr, ctx: &Eval) -> Result<Value> {
        use ast::{BinaryOperator as B, Expr as E, UnaryOperator as U};
        match e {
            E::Identifier(id) => {
                let names = [ident(id)];
                self.lookup(&names, ctx).or_else(|original| {
                    if !matches!(&original, Error::Invalid(m) if m.starts_with("unknown SQL column")) { return Err(original); }
                    for outer in self.outer.iter().rev() {
                        if let Ok(v) = self.lookup(&names, outer) {
                            return Ok(v);
                        }
                    }
                    Err(original)
                })
            }
            E::CompoundIdentifier(ids) => {
                let names = ids.iter().map(ident).collect::<Vec<_>>();
                self.lookup(&names, ctx).or_else(|original| {
                    if !matches!(&original, Error::Invalid(m) if m.starts_with("unknown SQL column")) { return Err(original); }
                    for outer in self.outer.iter().rev() {
                        if let Ok(v) = self.lookup(&names, outer) {
                            return Ok(v);
                        }
                    }
                    Err(original)
                })
            }
            E::Value(v) => match &v.value {
                ast::Value::Null => Ok(Value::Null),
                ast::Value::Boolean(b) => Ok(Value::Boolean(*b)),
                ast::Value::SingleQuotedString(s) => Ok(Value::Text(s.clone())),
                ast::Value::Number(n, _) => {
                    if n.contains(['.', 'e', 'E']) {
                        let v = n
                            .parse::<f64>()
                            .map_err(|_| Error::Invalid("float literal".into()))?;
                        if !v.is_finite() {
                            return Err(Error::Invalid("nonfinite SQL literal".into()));
                        }
                        Ok(Value::Float(v))
                    } else {
                        n.parse::<i64>()
                            .map(Value::Integer)
                            .map_err(|_| Error::Invalid("integer literal overflow".into()))
                    }
                }
                ast::Value::Placeholder(p) => {
                    let n = p
                        .strip_prefix(":opendb_parameter_")
                        .and_then(|v| v.parse::<usize>().ok())
                        .ok_or_else(|| Error::Invalid("unbound SQL parameter".into()))?;
                    let v = self
                        .parameters
                        .get(n)
                        .cloned()
                        .ok_or_else(|| Error::Invalid("missing SQL parameter".into()))?;
                    if matches!(&v,Value::Float(f) if !f.is_finite()) {
                        return Err(Error::Invalid("nonfinite parameter".into()));
                    }
                    Ok(v)
                }
                ast::Value::HexStringLiteral(s) => {
                    if s.len() % 2 != 0 || !s.is_ascii() {
                        return Err(Error::Invalid("hex BLOB".into()));
                    }
                    Ok(Value::Blob(
                        (0..s.len())
                            .step_by(2)
                            .map(|i| {
                                u8::from_str_radix(&s[i..i + 2], 16)
                                    .map_err(|_| Error::Invalid("hex BLOB".into()))
                            })
                            .collect::<Result<Vec<_>>>()?,
                    ))
                }
                _ => unsupported("literal"),
            },
            E::Nested(e) => self.eval(e, ctx),
            E::UnaryOp { op, expr } => {
                let v = self.eval(expr, ctx)?;
                match op {
                    U::Not => Ok(boolean(truth(&v)?.map(|b| !b))),
                    U::Plus => {
                        if v != Value::Null {
                            numeric(&v)?;
                        }
                        Ok(v)
                    }
                    U::Minus => match v {
                        Value::Null => Ok(Value::Null),
                        Value::Integer(i) => i
                            .checked_neg()
                            .map(Value::Integer)
                            .ok_or_else(|| Error::Invalid("integer negation overflow".into())),
                        Value::Float(f) => Ok(Value::Float(-f)),
                        _ => unsupported("numeric negation"),
                    },
                    _ => unsupported("unary operator"),
                }
            }
            E::BinaryOp { left, op, right } => {
                if matches!(op, B::Plus | B::Minus)
                    && (matches!(left.as_ref(), E::Interval(_))
                        || matches!(right.as_ref(), E::Interval(_)))
                {
                    let (ts_expr, iv, subtract) = match (left.as_ref(), op, right.as_ref()) {
                        (_, B::Plus, E::Interval(iv)) => (left.as_ref(), iv, false),
                        (_, B::Minus, E::Interval(iv)) => (left.as_ref(), iv, true),
                        (E::Interval(iv), B::Plus, _) => (right.as_ref(), iv, false),
                        _ => return Err(Error::Invalid("unsupported INTERVAL arithmetic".into())),
                    };
                    let ts_val = self.eval(ts_expr, ctx)?;
                    let spec = self.eval_interval_spec(iv, ctx)?;
                    if ts_val == Value::Null {
                        return Ok(Value::Null);
                    }
                    let dt = super::functions::parse_naive_dt(&ts_val)?;
                    let shifted = super::functions::apply_interval(dt, spec, subtract)?;
                    return Ok(Value::Text(super::functions::format_dt(shifted)));
                }
                let a = self.eval(left, ctx)?;
                if matches!(op, B::And | B::Or) {
                    let a = truth(&a)?;
                    if matches!((op, a), (B::And, Some(false)) | (B::Or, Some(true))) {
                        return Ok(boolean(a));
                    }
                    let b = truth(&self.eval(right, ctx)?)?;
                    return Ok(boolean(match op {
                        B::And => {
                            if b == Some(false) {
                                Some(false)
                            } else if a == Some(true) && b == Some(true) {
                                Some(true)
                            } else {
                                None
                            }
                        }
                        _ => {
                            if b == Some(true) {
                                Some(true)
                            } else if a == Some(false) && b == Some(false) {
                                Some(false)
                            } else {
                                None
                            }
                        }
                    }));
                }
                let b = self.eval(right, ctx)?;
                if matches!(op, B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq) {
                    if a == Value::Null || b == Value::Null {
                        return Ok(Value::Null);
                    }
                    let c = compare(&a, &b)?;
                    return Ok(Value::Boolean(match op {
                        B::Eq => c.is_eq(),
                        B::NotEq => !c.is_eq(),
                        B::Lt => c.is_lt(),
                        B::LtEq => !c.is_gt(),
                        B::Gt => c.is_gt(),
                        B::GtEq => !c.is_lt(),
                        _ => unreachable!(),
                    }));
                }
                if matches!(op, B::Glob) {
                    if a == Value::Null || b == Value::Null {
                        return Ok(Value::Null);
                    };
                    return Ok(Value::Boolean(glob(&text(&a), &text(&b), &self.budget)?));
                }
                if matches!(op, B::Arrow | B::LongArrow) {
                    return super::functions::json_arrow(&a, &b, matches!(op, B::LongArrow));
                }
                if matches!(
                    op,
                    B::Regexp
                        | B::PGRegexMatch
                        | B::PGRegexIMatch
                        | B::PGRegexNotMatch
                        | B::PGRegexNotIMatch
                ) {
                    if a == Value::Null || b == Value::Null {
                        return Ok(Value::Null);
                    }
                    let flags = if matches!(op, B::PGRegexIMatch | B::PGRegexNotIMatch) {
                        "i"
                    } else {
                        ""
                    };
                    let hit =
                        super::regex_engine::is_match(&text(&a), &text(&b), flags, &self.budget)?;
                    let negate = matches!(op, B::PGRegexNotMatch | B::PGRegexNotIMatch);
                    return Ok(Value::Boolean(hit != negate));
                }
                arithmetic(a, op, b)
            }
            E::RLike {
                negated,
                expr,
                pattern,
                ..
            } => {
                let a = self.eval(expr, ctx)?;
                let b = self.eval(pattern, ctx)?;
                if a == Value::Null || b == Value::Null {
                    return Ok(Value::Null);
                }
                let hit = super::regex_engine::is_match(&text(&a), &text(&b), "", &self.budget)?;
                Ok(Value::Boolean(hit != *negated))
            }
            E::Extract { field, expr, .. } => {
                let v = self.eval(expr, ctx)?;
                super::functions::eval_date_part(&field.to_string(), &v)
            }
            E::Interval(iv) => {
                let s = self.eval(&iv.value, ctx)?;
                if s == Value::Null {
                    return Ok(Value::Null);
                }
                let mut out = text(&s);
                if let Some(f) = &iv.leading_field {
                    out.push(' ');
                    out.push_str(&f.to_string());
                }
                Ok(Value::Text(out))
            }
            E::Position { expr, r#in } => {
                let ned = self.eval(expr, ctx)?;
                let hay = self.eval(r#in, ctx)?;
                super::functions::scalar_ext("strpos", &[hay, ned])
            }
            E::Trim {
                trim_where,
                trim_what,
                expr,
                trim_characters,
            } => {
                let v = self.eval(expr, ctx)?;
                if v == Value::Null {
                    return Ok(Value::Null);
                }
                let chars = if let Some(w) = trim_what {
                    let wv = self.eval(w, ctx)?;
                    if wv == Value::Null {
                        return Ok(Value::Null);
                    }
                    Some(text(&wv))
                } else if let Some(cs) = trim_characters {
                    let mut acc = String::new();
                    for ce in cs {
                        let cv = self.eval(ce, ctx)?;
                        if cv == Value::Null {
                            return Ok(Value::Null);
                        }
                        acc.push_str(&text(&cv));
                    }
                    Some(acc)
                } else {
                    None
                };
                Ok(Value::Text(super::functions::trim_str(
                    &text(&v),
                    chars.as_deref(),
                    *trim_where,
                )))
            }
            E::Ceil { expr, field } | E::Floor { expr, field } => {
                let v = self.eval(expr, ctx)?;
                if v == Value::Null {
                    return Ok(Value::Null);
                }
                let is_ceil = matches!(e, E::Ceil { .. });
                let scale = match field {
                    ast::CeilFloorKind::Scale(vs) => match &vs.value {
                        ast::Value::Number(n, false) => n
                            .parse::<i32>()
                            .map_err(|_| Error::Invalid("invalid CEIL/FLOOR scale".into()))?,
                        _ => return Err(Error::Invalid("invalid CEIL/FLOOR scale".into())),
                    },
                    ast::CeilFloorKind::DateTimeField(ast::DateTimeField::NoDateTime) => 0,
                    _ => return unsupported("CEIL/FLOOR field"),
                };
                let x = numeric(&v)?;
                let res = if scale == 0 {
                    if is_ceil { x.ceil() } else { x.floor() }
                } else {
                    let factor = 10f64.powi(scale.clamp(-30, 30));
                    let scaled = if is_ceil {
                        (x * factor).ceil()
                    } else {
                        (x * factor).floor()
                    };
                    scaled / factor
                };
                if !res.is_finite() {
                    return Err(Error::Invalid("floating arithmetic overflow".into()));
                }
                Ok(Value::Float(res))
            }
            E::IsNull(e) => Ok(Value::Boolean(self.eval(e, ctx)? == Value::Null)),
            E::IsNotNull(e) => Ok(Value::Boolean(self.eval(e, ctx)? != Value::Null)),
            E::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let v = self.eval(expr, ctx)?;
                let a = self.eval(low, ctx)?;
                let b = self.eval(high, ctx)?;
                let lower = if v == Value::Null || a == Value::Null {
                    None
                } else {
                    Some(!compare(&v, &a)?.is_lt())
                };
                let upper = if v == Value::Null || b == Value::Null {
                    None
                } else {
                    Some(!compare(&v, &b)?.is_gt())
                };
                let r = if lower == Some(false) || upper == Some(false) {
                    Some(false)
                } else if lower == Some(true) && upper == Some(true) {
                    Some(true)
                } else {
                    None
                };
                Ok(boolean(r.map(|b| b != *negated)))
            }
            E::In {
                expr,
                target,
                negated,
                global: false,
            } => {
                let v = self.eval(expr, ctx)?;
                let mut values = vec![];
                match target {
                    ast::InTarget::List(list) => {
                        for e in list {
                            values.push(self.eval(e, ctx)?)
                        }
                    }
                    ast::InTarget::Subquery(q) => {
                        self.outer.push(ctx.clone());
                        let r = self.query(q);
                        self.outer.pop();
                        let r = r?;
                        if r.fields.len() != 1 {
                            return Err(Error::Invalid("IN subquery requires one column".into()));
                        }
                        values.extend(r.rows.iter().map(|r| r.values[0].clone()));
                    }
                    _ => return unsupported("IN target"),
                }
                let mut unknown = false;
                for x in values {
                    if x == Value::Null || v == Value::Null {
                        unknown = true
                    } else if compare(&v, &x)?.is_eq() {
                        return Ok(Value::Boolean(!negated));
                    }
                }
                Ok(if unknown {
                    Value::Null
                } else {
                    Value::Boolean(*negated)
                })
            }
            E::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let operand = operand.as_ref().map(|e| self.eval(e, ctx)).transpose()?;
                for branch in conditions {
                    let v = self.eval(&branch.condition, ctx)?;
                    let matched = if let Some(o) = &operand {
                        *o != Value::Null && v != Value::Null && compare(o, &v)?.is_eq()
                    } else {
                        truth(&v)? == Some(true)
                    };
                    if matched {
                        return self.eval(&branch.result, ctx);
                    }
                }
                else_result
                    .as_ref()
                    .map_or(Ok(Value::Null), |e| self.eval(e, ctx))
            }
            E::Cast {
                expr,
                data_type,
                kind:
                    cast_kind @ (ast::CastKind::Cast
                    | ast::CastKind::DoubleColon
                    | ast::CastKind::TryCast
                    | ast::CastKind::SafeCast),
                format: None,
            } => {
                let v = self.eval(expr, ctx)?;
                super::functions::eval_cast_value(
                    v,
                    data_type,
                    matches!(cast_kind, ast::CastKind::TryCast | ast::CastKind::SafeCast),
                )
            }
            E::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let mut values = vec![
                    self.eval(expr, ctx)?,
                    match substring_from {
                        Some(e) => self.eval(e, ctx)?,
                        None => Value::Integer(1),
                    },
                ];
                if let Some(e) = substring_for {
                    values.push(self.eval(e, ctx)?);
                }
                scalar("substr", &values)
            }
            E::Function(f) => self.function(f, ctx),
            E::Subquery(q) => {
                self.outer.push(ctx.clone());
                let r = self.query(q);
                self.outer.pop();
                let r = r?;
                if r.fields.len() != 1 || r.rows.len() > 1 {
                    return Err(Error::Invalid("scalar subquery shape".into()));
                }
                Ok(r.rows.first().map_or(Value::Null, |r| r.values[0].clone()))
            }
            E::Exists { subquery, negated } => {
                self.outer.push(ctx.clone());
                let r = self.query(subquery);
                self.outer.pop();
                Ok(Value::Boolean(!r?.rows.is_empty() != *negated))
            }
            E::Like {
                negated,
                any: false,
                expr,
                pattern,
                escape_char,
            } => {
                let v = self.eval(expr, ctx)?;
                let p = self.eval(pattern, ctx)?;
                if v == Value::Null || p == Value::Null {
                    return Ok(Value::Null);
                }
                let escape = escape_char
                    .as_ref()
                    .map(|e| self.eval(e, ctx).map(|v| text(&v)))
                    .transpose()?;
                Ok(Value::Boolean(
                    like(&text(&v), &text(&p), escape.as_deref(), false)? != *negated,
                ))
            }
            E::ILike {
                negated,
                any: false,
                expr,
                pattern,
                escape_char,
            } => {
                let v = self.eval(expr, ctx)?;
                let p = self.eval(pattern, ctx)?;
                if v == Value::Null || p == Value::Null {
                    return Ok(Value::Null);
                }
                let escape = escape_char
                    .as_ref()
                    .map(|e| self.eval(e, ctx).map(|v| text(&v)))
                    .transpose()?;
                Ok(Value::Boolean(
                    like(&text(&v), &text(&p), escape.as_deref(), true)? != *negated,
                ))
            }
            _ => unsupported("expression"),
        }
    }
    fn eval_interval_spec(
        &mut self,
        iv: &ast::Interval,
        ctx: &Eval,
    ) -> Result<super::functions::IntervalSpec> {
        let val = self.eval(&iv.value, ctx)?;
        super::functions::parse_interval(&text(&val), iv.leading_field.as_ref())
    }
    fn function(&mut self, f: &ast::Function, ctx: &Eval) -> Result<Value> {
        if f.over.is_some() {
            return self.window_function(f, ctx);
        }
        let name = object(&f.name)?;
        if matches!(f.args, ast::FunctionArguments::None) {
            return super::functions::scalar_ext(&name, &[]);
        }
        let (args, distinct, clauses) = function_args_opt(f)?;
        if aggregate_name(&name) && (args.len() <= 1 || !matches!(name.as_str(), "min" | "max")) {
            let rows = ctx
                .group
                .as_ref()
                .ok_or_else(|| Error::Invalid("aggregate outside grouped context".into()))?;
            let order_clauses: Vec<&ast::OrderByExpr> = clauses
                .iter()
                .filter_map(|c| match c {
                    ast::FunctionArgumentClause::OrderBy(obs) => Some(obs.iter()),
                    _ => None,
                })
                .flatten()
                .collect();
            let within_group_p = if !f.within_group.is_empty() {
                let p_val = self.eval(
                    arg_expr(args.first().ok_or_else(|| {
                        Error::Invalid("WITHIN GROUP aggregate missing parameter".into())
                    })?)?,
                    &self.empty_eval()?,
                )?;
                if p_val == Value::Null {
                    None
                } else {
                    let mut p = numeric(&p_val)?;
                    if matches!(f.within_group[0].options.sort, Some(ast::OrderBySort::Desc)) {
                        p = 1.0 - p;
                    }
                    Some(p)
                }
            } else {
                None
            };
            let mut entries: Vec<(Value, Option<Value>, Vec<Value>)> = Vec::new();
            let mut charges = Vec::new();
            for row in rows.iter() {
                self.budget.step()?;
                let row_ctx = Eval::new(ctx.fields.clone(), row.clone());
                if let Some(filter) = &f.filter
                    && truth(&self.eval(filter, &row_ctx)?)? != Some(true)
                {
                    continue;
                }
                let value = if !f.within_group.is_empty() {
                    self.eval(&f.within_group[0].expr, &row_ctx)?
                } else if matches!(
                    args.first(),
                    Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard))
                ) {
                    Value::Integer(1)
                } else {
                    self.eval(
                        arg_expr(
                            args.first()
                                .ok_or_else(|| Error::Invalid("aggregate argument count".into()))?,
                        )?,
                        &row_ctx,
                    )?
                };
                let extra = if f.within_group.is_empty() && args.len() >= 2 {
                    Some(self.eval(arg_expr(&args[1])?, &row_ctx)?)
                } else {
                    None
                };
                let mut okeys = Vec::with_capacity(order_clauses.len());
                for ob in &order_clauses {
                    okeys.push(self.eval(&ob.expr, &row_ctx)?);
                }
                charges.push(
                    self.budget
                        .charge(value_bytes(std::slice::from_ref(&value)).saturating_add(32))?,
                );
                entries.push((value, extra, okeys));
            }
            if !order_clauses.is_empty() && entries.len() > 1 {
                for col in 0..order_clauses.len() {
                    let mut first = None;
                    for (_, _, ok) in &entries {
                        if ok[col] != Value::Null {
                            if let Some(old) = first {
                                compare(old, &ok[col])?;
                            } else {
                                first = Some(&ok[col]);
                            }
                        }
                    }
                }
                opendb_common::sort_with_cancellation(
                    &mut entries,
                    |(_, _, ak), (_, _, bk)| {
                        for ((a, b), ob) in ak.iter().zip(bk).zip(&order_clauses) {
                            let desc = matches!(ob.options.sort, Some(ast::OrderBySort::Desc));
                            let nulls = ob.options.nulls_first.unwrap_or(!desc);
                            let c = super::query::order_value(a, b, desc, nulls);
                            if !c.is_eq() {
                                return c;
                            }
                        }
                        Cmp::Equal
                    },
                    &self.budget.cancellation,
                )?;
            }
            let mut seen = HashSet::new();
            let mut values = Vec::with_capacity(entries.len());
            let mut extras = Vec::new();
            for (value, extra, _) in entries {
                if distinct {
                    let k = key(std::slice::from_ref(&value))?;
                    if !seen.insert(k.clone()) {
                        continue;
                    }
                    charges.push(self.budget.charge(k.len().saturating_add(64))?);
                }
                values.push(value);
                if let Some(ev) = extra {
                    extras.push(ev);
                }
            }
            return if !f.within_group.is_empty() {
                if within_group_p.is_none() {
                    Ok(Value::Null)
                } else {
                    super::functions::statistical_aggregate(&name, &values, &extras, within_group_p)
                }
            } else if args.len() >= 2 {
                aggregate_with_extra(&name, &values, &extras, None)
            } else {
                aggregate(&name, &values)
            };
        }
        if distinct
            || f.filter.is_some()
            || !clauses.is_empty()
            || !f.within_group.is_empty()
            || f.null_treatment.is_some()
        {
            return unsupported("scalar function modifier");
        }
        if name == "date_add" || name == "date_sub" {
            let [ts_arg, iv_arg] = args else {
                return Err(Error::Invalid(
                    "DATE_ADD/DATE_SUB expects 2 arguments".into(),
                ));
            };
            let ts_val = self.eval(arg_expr(ts_arg)?, ctx)?;
            let iv_expr = arg_expr(iv_arg)?;
            let spec = if let ast::Expr::Interval(iv) = iv_expr {
                self.eval_interval_spec(iv, ctx)?
            } else {
                let iv_val = self.eval(iv_expr, ctx)?;
                if iv_val == Value::Null {
                    return Ok(Value::Null);
                }
                super::functions::parse_interval(&text(&iv_val), None)?
            };
            if ts_val == Value::Null {
                return Ok(Value::Null);
            }
            let dt = super::functions::parse_naive_dt(&ts_val)?;
            let shifted = super::functions::apply_interval(dt, spec, name == "date_sub")?;
            return Ok(Value::Text(super::functions::format_dt(shifted)));
        }
        if matches!(
            name.as_str(),
            "regexp_matches" | "regexp_full_match" | "regexp_extract" | "regexp_replace"
        ) {
            let mut v = Vec::with_capacity(args.len());
            for a in args {
                v.push(self.eval(arg_expr(a)?, ctx)?);
            }
            return self.eval_regex_function(&name, &v);
        }
        if name == "if" || name == "iif" {
            let [cond_arg, then_arg, else_arg] = args else {
                return Err(Error::Invalid("IF/IIF expects 3 arguments".into()));
            };
            let cond = self.eval(arg_expr(cond_arg)?, ctx)?;
            return if truth(&cond)? == Some(true) {
                self.eval(arg_expr(then_arg)?, ctx)
            } else {
                self.eval(arg_expr(else_arg)?, ctx)
            };
        }
        if name == "coalesce" || name == "ifnull" {
            if args.len() < 2 || (name == "ifnull" && args.len() != 2) {
                return Err(Error::Invalid("COALESCE/IFNULL argument count".into()));
            }
            for a in args {
                let v = self.eval(arg_expr(a)?, ctx)?;
                if v != Value::Null {
                    return Ok(v);
                }
            }
            return Ok(Value::Null);
        }
        let mut v = vec![];
        for a in args {
            v.push(self.eval(arg_expr(a)?, ctx)?)
        }
        if name == "nullif" {
            if v.len() != 2 {
                return Err(Error::Invalid("NULLIF argument count".into()));
            }
            return Ok(
                if v[0] != Value::Null && v[1] != Value::Null && compare(&v[0], &v[1])?.is_eq() {
                    Value::Null
                } else {
                    v[0].clone()
                },
            );
        }
        if matches!(name.as_str(), "min" | "max") && v.len() >= 2 {
            if v.contains(&Value::Null) {
                return Ok(Value::Null);
            }
            let mut result = v[0].clone();
            for x in v.iter().skip(1) {
                let c = compare(x, &result)?;
                if (name == "min" && c.is_lt()) || (name == "max" && c.is_gt()) {
                    result = x.clone()
                }
            }
            return Ok(result);
        }
        scalar(&name, &v)
    }

    fn eval_regex_function(&self, name: &str, v: &[Value]) -> Result<Value> {
        if v.first().is_some_and(|x| *x == Value::Null)
            || v.get(1).is_some_and(|x| *x == Value::Null)
        {
            return Ok(Value::Null);
        }
        match (name, v) {
            ("regexp_matches" | "regexp_full_match", [s, pat, rest @ ..]) => {
                let flags = match rest {
                    [] => String::new(),
                    [f] if *f == Value::Null => return Ok(Value::Null),
                    [f] => text(f),
                    _ => return Err(Error::Invalid("REGEXP argument count".into())),
                };
                let ok = if name == "regexp_full_match" {
                    super::regex_engine::full_match(&text(s), &text(pat), &flags, &self.budget)?
                } else {
                    super::regex_engine::is_match(&text(s), &text(pat), &flags, &self.budget)?
                };
                Ok(Value::Boolean(ok))
            }
            ("regexp_extract", [s, pat, rest @ ..]) => {
                let (group, flags) = match rest {
                    [] => (0usize, String::new()),
                    [Value::Integer(g)] => (
                        usize::try_from(*g).map_err(|_| {
                            Error::Invalid("REGEXP_EXTRACT group must be non-negative".into())
                        })?,
                        String::new(),
                    ),
                    [Value::Integer(g), f] => {
                        if *f == Value::Null {
                            return Ok(Value::Null);
                        }
                        (
                            usize::try_from(*g).map_err(|_| {
                                Error::Invalid("REGEXP_EXTRACT group must be non-negative".into())
                            })?,
                            text(f),
                        )
                    }
                    [g, ..] if *g == Value::Null => return Ok(Value::Null),
                    _ => return Err(Error::Invalid("REGEXP_EXTRACT argument error".into())),
                };
                Ok(
                    super::regex_engine::extract(
                        &text(s),
                        &text(pat),
                        group,
                        &flags,
                        &self.budget,
                    )?
                    .map_or(Value::Null, Value::Text),
                )
            }
            ("regexp_replace", [s, pat, repl, rest @ ..]) => {
                if *repl == Value::Null {
                    return Ok(Value::Null);
                }
                let flags = match rest {
                    [] => String::new(),
                    [f] if *f == Value::Null => return Ok(Value::Null),
                    [f] => text(f),
                    _ => return Err(Error::Invalid("REGEXP_REPLACE argument count".into())),
                };
                Ok(Value::Text(super::regex_engine::replace(
                    &text(s),
                    &text(pat),
                    &text(repl),
                    &flags,
                    &self.budget,
                )?))
            }
            _ => Err(Error::Invalid("invalid REGEXP function arguments".into())),
        }
    }
}
pub(super) fn aggregate(name: &str, values: &[Value]) -> Result<Value> {
    let nonnull = values
        .iter()
        .filter(|v| **v != Value::Null)
        .collect::<Vec<_>>();
    match name {
        "count" => i64::try_from(nonnull.len())
            .map(Value::Integer)
            .map_err(|_| Error::Invalid("COUNT overflow".into())),
        "min" | "max" => {
            let Some(first) = nonnull.first() else {
                return Ok(Value::Null);
            };
            let mut v = (*first).clone();
            for x in nonnull.iter().skip(1) {
                let c = compare(x, &v)?;
                if (name == "min" && c.is_lt()) || (name == "max" && c.is_gt()) {
                    v = (*x).clone()
                }
            }
            Ok(v)
        }
        "avg" => {
            let mut avg = opendb_executor::RunningAverage::default();
            for v in values {
                avg.consume(v)?
            }
            Ok(avg.value())
        }
        "sum" => {
            if nonnull.is_empty() {
                return Ok(Value::Null);
            }
            if nonnull.iter().all(|v| matches!(v, Value::Integer(_))) {
                let mut sum = 0i64;
                for v in nonnull {
                    let Value::Integer(v) = v else { unreachable!() };
                    sum = sum
                        .checked_add(*v)
                        .ok_or_else(|| Error::Invalid("SUM integer overflow".into()))?
                }
                Ok(Value::Integer(sum))
            } else {
                let mut sum = 0.0;
                for v in nonnull {
                    sum += numeric(v)?
                }
                if !sum.is_finite() {
                    return Err(Error::Invalid("SUM floating overflow".into()));
                }
                Ok(Value::Float(sum))
            }
        }
        "json_group_array" => Ok(Value::Text(
            serde_json::to_string(&values.iter().map(to_json).collect::<Vec<_>>())
                .map_err(|_| Error::Invalid("JSON aggregate".into()))?,
        )),
        "group_concat" => Ok(if nonnull.is_empty() {
            Value::Null
        } else {
            Value::Text(
                nonnull
                    .iter()
                    .map(|v| text(v))
                    .collect::<Vec<_>>()
                    .join(","),
            )
        }),
        _ => super::functions::statistical_aggregate(name, values, &[], None),
    }
}
pub(super) fn aggregate_with_extra(
    name: &str,
    values: &[Value],
    extra: &[Value],
    within_group_p: Option<f64>,
) -> Result<Value> {
    if matches!(
        name,
        "count" | "min" | "max" | "avg" | "sum" | "json_group_array"
    ) {
        aggregate(name, values)
    } else {
        super::functions::statistical_aggregate(name, values, extra, within_group_p)
    }
}
pub(super) fn to_json(v: &Value) -> serde_json::Value {
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Boolean(b) => (*b).into(),
        Value::Integer(i) => (*i).into(),
        Value::Float(f) => serde_json::Number::from_f64(*f)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        Value::Text(s) => s.clone().into(),
        Value::Blob(b) => String::from_utf8_lossy(b).to_string().into(),
    }
}
pub(super) fn from_json(v: &serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Integer(i64::from(*b)),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(Value::Integer)
            .unwrap_or_else(|| Value::Float(n.as_f64().unwrap_or(0.0))),
        serde_json::Value::String(s) => Value::Text(s.clone()),
        _ => Value::Text(v.to_string()),
    }
}
fn scalar(name: &str, v: &[Value]) -> Result<Value> {
    if !matches!(
        name,
        "json_extract"
            | "json_type"
            | "json_valid"
            | "json_array"
            | "json_object"
            | "json_array_length"
            | "json_keys"
            | "to_json"
            | "concat"
            | "concat_ws"
            | "greatest"
            | "least"
    ) && v.contains(&Value::Null)
    {
        return Ok(Value::Null);
    }
    match (name, v) {
        ("length", [Value::Text(s)]) => Ok(Value::Integer(s.chars().count() as i64)),
        ("length", [Value::Blob(b)]) => Ok(Value::Integer(b.len() as i64)),
        ("lower", [x]) => Ok(Value::Text(text(x).to_ascii_lowercase())),
        ("upper", [x]) => Ok(Value::Text(text(x).to_ascii_uppercase())),
        ("trim", [x]) => Ok(Value::Text(text(x).trim_matches(' ').into())),
        ("substr" | "substring", [s, Value::Integer(start), rest @ ..]) if rest.len() <= 1 => {
            let chars = text(s).chars().collect::<Vec<_>>();
            let length = chars.len() as i64;
            let original_start = *start;
            let mut start = if *start > 0 {
                *start - 1
            } else if *start < 0 {
                length.saturating_add(*start)
            } else {
                0
            };
            let mut count = match rest {
                [] => length,
                [Value::Integer(n)] => *n,
                _ => return Err(Error::Invalid("SUBSTR length".into())),
            };
            if original_start == 0 && !rest.is_empty() && count > 0 {
                count -= 1;
            }
            if count < 0 {
                let end = start;
                start = start.saturating_add(count);
                count = end.saturating_sub(start)
            }
            let lo = start.clamp(0, length) as usize;
            let hi = start.saturating_add(count).clamp(lo as i64, length) as usize;
            Ok(Value::Text(chars[lo..hi].iter().collect()))
        }
        ("abs", [Value::Integer(i)]) => i
            .checked_abs()
            .map(Value::Integer)
            .ok_or_else(|| Error::Invalid("ABS overflow".into())),
        ("abs", [x]) => Ok(Value::Float(numeric(x)?.abs())),
        ("floor", [x]) => Ok(Value::Float(numeric(x)?.floor())),
        ("ceil" | "ceiling", [x]) => Ok(Value::Float(numeric(x)?.ceil())),
        ("round", [x]) => Ok(Value::Float(numeric(x)?.round())),
        ("json_valid", [x]) => Ok(Value::Integer(i64::from(
            serde_json::from_str::<serde_json::Value>(&text(x)).is_ok(),
        ))),
        ("json_extract" | "json_type", [source, path]) => {
            if source == &Value::Null || path == &Value::Null {
                return Ok(Value::Null);
            }
            let mut json: serde_json::Value = serde_json::from_str(&text(source))
                .map_err(|_| Error::Invalid("malformed JSON".into()))?;
            let path = text(path);
            if path != "$" {
                let suffix = path
                    .strip_prefix("$.")
                    .ok_or_else(|| Error::Unsupported("JSON path syntax".into()))?;
                for part in suffix.split('.') {
                    let Some(next) = json.get(part) else {
                        return Ok(Value::Null);
                    };
                    json = next.clone();
                }
            }
            if name == "json_type" {
                Ok(Value::Text(json_type(&json).into()))
            } else {
                Ok(from_json(&json))
            }
        }
        ("plost_local_hour" | "plost_local_day_hour", [Value::Integer(ts), Value::Text(zone)]) => {
            let zone: chrono_tz::Tz = zone
                .parse()
                .map_err(|_| Error::Invalid("unknown IANA time zone".into()))?;
            let date = zone
                .timestamp_opt(*ts, 0)
                .single()
                .ok_or_else(|| Error::Invalid("timestamp out of range".into()))?;
            let day = if name == "plost_local_hour" {
                i64::from(date.weekday().num_days_from_monday() + 1)
            } else {
                date.date_naive()
                    .signed_duration_since(
                        chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch"),
                    )
                    .num_days()
            };
            Ok(Value::Integer(day * 24 + i64::from(date.hour())))
        }
        (
            "strftime",
            [
                Value::Text(format),
                Value::Integer(ts),
                Value::Text(modifier),
            ],
        ) if modifier == "unixepoch" => {
            let dt = chrono::DateTime::from_timestamp(*ts, 0)
                .ok_or_else(|| Error::Invalid("timestamp out of range".into()))?;
            if chrono::format::StrftimeItems::new(format)
                .any(|i| matches!(i, chrono::format::Item::Error))
            {
                return Ok(Value::Null);
            }
            Ok(Value::Text(dt.format(format).to_string()))
        }
        _ => super::functions::scalar_ext(name, v),
    }
}
pub(super) fn json_type(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(true) => "true",
        serde_json::Value::Bool(false) => "false",
        serde_json::Value::Number(n) if n.is_i64() => "integer",
        serde_json::Value::Number(_) => "real",
        serde_json::Value::String(_) => "text",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}
fn like(value: &str, pattern: &str, escape: Option<&str>, unicode_ci: bool) -> Result<bool> {
    let escape = match escape {
        None => None,
        Some(s) => {
            let mut c = s.chars();
            let first = c
                .next()
                .ok_or_else(|| Error::Invalid("LIKE escape must be one character".into()))?;
            if c.next().is_some() {
                return Err(Error::Invalid("LIKE escape must be one character".into()));
            }
            Some(first)
        }
    };
    let mut pattern = pattern.chars();
    let mut tokens = vec![];
    while let Some(c) = pattern.next() {
        if Some(c) == escape {
            tokens.push((
                pattern
                    .next()
                    .ok_or_else(|| Error::Invalid("incomplete LIKE escape".into()))?,
                false,
            ))
        } else {
            tokens.push((c, c == '%' || c == '_'))
        }
    }
    let chars = value.chars().collect::<Vec<_>>();
    let (mut i, mut j, mut star, mut retry) = (0, 0, None, 0);
    while i < chars.len() {
        if j < tokens.len()
            && ((tokens[j].1 && tokens[j].0 == '_')
                || (!tokens[j].1
                    && (tokens[j].0.eq_ignore_ascii_case(&chars[i])
                        || (unicode_ci && tokens[j].0.to_lowercase().eq(chars[i].to_lowercase())))))
        {
            i += 1;
            j += 1;
        } else if j < tokens.len() && tokens[j] == ('%', true) {
            star = Some(j);
            retry = i;
            j += 1;
        } else if let Some(s) = star {
            retry += 1;
            i = retry;
            j = s + 1;
        } else {
            return Ok(false);
        }
    }
    while j < tokens.len() && tokens[j] == ('%', true) {
        j += 1
    }
    Ok(j == tokens.len())
}

// SQLite GLOB: case-sensitive Unicode literals, *, ?, bracket/range classes.
fn glob(value: &str, pattern: &str, budget: &Budget) -> Result<bool> {
    enum G {
        Star,
        Any,
        Char(char),
        Class(bool, Vec<(char, char)>),
    }
    let p = pattern.chars().collect::<Vec<_>>();
    let mut tokens = vec![];
    let mut j = 0;
    while j < p.len() {
        budget.step()?;
        match p[j] {
            '*' => tokens.push(G::Star),
            '?' => tokens.push(G::Any),
            '[' => {
                j += 1;
                let negate = p.get(j) == Some(&'^');
                if negate {
                    j += 1
                };
                let mut ranges = vec![];
                if p.get(j) == Some(&']') {
                    ranges.push((']', ']'));
                    j += 1;
                }
                while j < p.len() && p[j] != ']' {
                    let start = p[j];
                    j += 1;
                    if p.get(j) == Some(&'-') && p.get(j + 1).is_some_and(|c| *c != ']') {
                        ranges.push((start, p[j + 1]));
                        j += 2;
                    } else {
                        ranges.push((start, start));
                    }
                }
                if p.get(j) != Some(&']') {
                    return Ok(false);
                };
                tokens.push(G::Class(negate, ranges));
            }
            c => tokens.push(G::Char(c)),
        };
        j += 1;
    }
    let chars = value.chars().collect::<Vec<_>>();
    let (mut i, mut j, mut star, mut retry) = (0, 0, None, 0);
    while i < chars.len() {
        budget.step()?;
        let matches = tokens.get(j).is_some_and(|t| match t {
            G::Any => true,
            G::Char(c) => *c == chars[i],
            G::Class(neg, ranges) => {
                ranges.iter().any(|(a, b)| *a <= chars[i] && chars[i] <= *b) != *neg
            }
            _ => false,
        });
        if matches {
            i += 1;
            j += 1;
        } else if matches!(tokens.get(j), Some(G::Star)) {
            star = Some(j);
            retry = i;
            j += 1;
        } else if let Some(s) = star {
            retry += 1;
            i = retry;
            j = s + 1;
        } else {
            return Ok(false);
        }
    }
    while matches!(tokens.get(j), Some(G::Star)) {
        j += 1;
    }
    Ok(j == tokens.len())
}
