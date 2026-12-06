//! Full SQL window function and frame engine (ranking, navigation, aggregates, named windows, window-over-group).
use super::expr::{
    aggregate, aggregate_name, arg_expr, compare, function_args_raw, key, truth, value_bytes,
};
use super::query::order_value;
use super::*;
use std::{
    cmp::Ordering as Cmp,
    collections::{BTreeMap, HashSet},
};

pub(super) struct WindowCache {
    pub _rows: Arc<Vec<Row>>,
    pub values: Vec<Value>,
    pub _charge: Charge,
}

#[derive(Clone)]
enum ResolvedFrameBound {
    UnboundedPreceding,
    Preceding(Option<Value>),
    CurrentRow,
    Following(Option<Value>),
    UnboundedFollowing,
}

pub(super) fn has_window(expr: &ast::Expr) -> bool {
    use ast::Expr as E;
    match expr {
        E::Function(f) => {
            f.over.is_some()
                || f.filter.as_ref().is_some_and(|e| has_window(e))
                || matches!(&f.args, ast::FunctionArguments::List(l) if l.args.iter().any(|a| arg_expr(a).is_ok_and(has_window)))
        }
        E::Nested(e)
        | E::UnaryOp { expr: e, .. }
        | E::Cast { expr: e, .. }
        | E::IsNull(e)
        | E::IsNotNull(e) => has_window(e),
        E::BinaryOp { left, right, .. } => has_window(left) || has_window(right),
        E::Between {
            expr, low, high, ..
        } => has_window(expr) || has_window(low) || has_window(high),
        E::In { expr, target, .. } => {
            has_window(expr) || matches!(target, ast::InTarget::List(l) if l.iter().any(has_window))
        }
        E::Like {
            expr,
            pattern,
            escape_char,
            ..
        }
        | E::ILike {
            expr,
            pattern,
            escape_char,
            ..
        } => {
            has_window(expr)
                || has_window(pattern)
                || escape_char.as_ref().is_some_and(|e| has_window(e))
        }
        E::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            has_window(expr)
                || substring_from.as_ref().is_some_and(|e| has_window(e))
                || substring_for.as_ref().is_some_and(|e| has_window(e))
        }
        E::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_ref().is_some_and(|e| has_window(e))
                || conditions
                    .iter()
                    .any(|c| has_window(&c.condition) || has_window(&c.result))
                || else_result.as_ref().is_some_and(|e| has_window(e))
        }
        _ => false,
    }
}

fn is_window_only_name(name: &str) -> bool {
    matches!(
        name,
        "row_number"
            | "rank"
            | "dense_rank"
            | "ntile"
            | "percent_rank"
            | "cume_dist"
            | "lag"
            | "lead"
            | "first_value"
            | "last_value"
            | "nth_value"
    )
}

impl Engine<'_> {
    pub(super) fn resolve_window_spec(&self, over: &ast::WindowType) -> Result<ast::WindowSpec> {
        let spec = match over {
            ast::WindowType::WindowSpec(s) => s.clone(),
            ast::WindowType::NamedWindow(id) => {
                let name = ident(id);
                return self
                    .named_windows
                    .get(&name)
                    .cloned()
                    .ok_or_else(|| Error::Invalid(format!("unknown named window {name}")));
            }
        };
        let Some(base_id) = &spec.window_name else {
            return Ok(spec);
        };
        let base_name = ident(base_id);
        let base = self
            .named_windows
            .get(&base_name)
            .cloned()
            .ok_or_else(|| Error::Invalid(format!("unknown named window {base_name}")))?;
        if !base.partition_by.is_empty() && !spec.partition_by.is_empty() {
            return Err(Error::Invalid(
                "cannot override PARTITION BY of named window".into(),
            ));
        }
        if !base.order_by.is_empty() && !spec.order_by.is_empty() {
            return Err(Error::Invalid(
                "cannot override ORDER BY of named window".into(),
            ));
        }
        if base.window_frame.is_some() && spec.window_frame.is_some() {
            return Err(Error::Invalid(
                "cannot override frame clause of named window".into(),
            ));
        }
        Ok(ast::WindowSpec {
            window_name: None,
            partition_by: if spec.partition_by.is_empty() {
                base.partition_by
            } else {
                spec.partition_by
            },
            order_by: if spec.order_by.is_empty() {
                base.order_by
            } else {
                spec.order_by
            },
            window_frame: spec.window_frame.or(base.window_frame),
        })
    }

    pub(super) fn validate_window_function(
        &self,
        f: &ast::Function,
        fields: &[Field],
        aliases: &[String],
    ) -> Result<()> {
        let name = object(&f.name)?;
        let (args, distinct, clauses) = function_args_raw(f)?;
        let over = f
            .over
            .as_ref()
            .ok_or_else(|| Error::Invalid("expected OVER clause".into()))?;
        let spec = self.resolve_window_spec(over)?;
        let is_agg =
            aggregate_name(&name) && !(matches!(name.as_str(), "min" | "max") && args.len() > 1);
        let is_nav = matches!(
            name.as_str(),
            "lag" | "lead" | "first_value" | "last_value" | "nth_value"
        );
        if !is_agg && !is_window_only_name(&name) {
            return unsupported("window function");
        }
        if f.null_treatment.is_some() && !is_nav {
            return unsupported("NULL treatment on non-navigation window function");
        }
        if !f.within_group.is_empty() && !is_agg {
            return unsupported("WITHIN GROUP on window function");
        }
        if !clauses.is_empty() && !is_agg {
            return unsupported("window argument clauses");
        }
        if !is_agg && (distinct || f.filter.is_some()) {
            return unsupported("modifier on non-aggregate window function");
        }
        let n = args.len();
        let valid_count = match name.as_str() {
            "row_number" | "rank" | "dense_rank" | "percent_rank" | "cume_dist" => n == 0,
            "ntile" | "first_value" | "last_value" => n == 1,
            "nth_value" => n == 2,
            "lag" | "lead" => (1..=3).contains(&n),
            _ => {
                // Delegates aggregate arg count check while allowing FILTER/DISTINCT
                if matches!(name.as_str(), "min" | "max") {
                    n == 1
                } else {
                    true
                }
            }
        };
        if !valid_count {
            return Err(Error::Invalid("window function argument count".into()));
        }
        for arg in args {
            match arg {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard)
                    if name == "count" && !distinct => {}
                _ => self.validate_expr(arg_expr(arg)?, fields, aliases)?,
            }
        }
        if let Some(filter) = &f.filter {
            self.validate_expr(filter, fields, aliases)?;
        }
        for e in &spec.partition_by {
            self.validate_expr(e, fields, aliases)?;
        }
        for o in &spec.order_by {
            if o.with_fill.is_some() || matches!(o.options.sort, Some(ast::OrderBySort::Using(_))) {
                return unsupported("window ordering");
            }
            self.validate_expr(&o.expr, fields, aliases)?;
        }
        if let Some(frame) = &spec.window_frame {
            validate_frame_spec(
                &frame.units,
                &frame.start_bound,
                frame.end_bound.as_ref(),
                &spec.order_by,
                |e| self.validate_expr(e, fields, aliases),
            )?;
        }
        Ok(())
    }

    pub(super) fn window_function(&mut self, f: &ast::Function, ctx: &Eval) -> Result<Value> {
        let name = object(&f.name)?;
        let (args, distinct, clauses) = function_args_raw(f)?;
        let over = f
            .over
            .as_ref()
            .ok_or_else(|| Error::Invalid("expected OVER clause".into()))?;
        let spec = self.resolve_window_spec(over)?;
        let rows = ctx
            .window
            .as_ref()
            .ok_or_else(|| Error::Invalid("window function outside window context".into()))?;
        if rows.is_empty() {
            return Ok(Value::Null);
        }

        let cache_key = (
            Arc::as_ptr(rows) as usize,
            format!("{f}||{spec}||g={}", ctx.window_groups.is_some()),
        );
        if let Some(cached) = self.windows.get(&cache_key) {
            return Ok(cached.values[ctx.position].clone());
        }

        let mut charges = vec![
            self.budget
                .charge(rows.len().saturating_mul(std::mem::size_of::<Value>()))?,
        ];

        let mut partitions: BTreeMap<Vec<u8>, Vec<(usize, Vec<Value>)>> = BTreeMap::new();
        for (i, row) in rows.iter().enumerate() {
            self.budget.step()?;
            let c = row_eval_for_pos(ctx, rows, row, i);
            let mut partition = Vec::with_capacity(spec.partition_by.len());
            for e in &spec.partition_by {
                partition.push(self.eval(e, &c)?);
            }
            let partition_key = key(&partition)?;
            let mut order = Vec::with_capacity(spec.order_by.len());
            for e in &spec.order_by {
                if e.with_fill.is_some()
                    || matches!(e.options.sort, Some(ast::OrderBySort::Using(_)))
                {
                    return unsupported("window ordering");
                }
                order.push(self.eval(&e.expr, &c)?);
            }
            charges.push(
                self.budget.charge(
                    partition_key
                        .len()
                        .saturating_add(96)
                        .saturating_add(value_bytes(&order)),
                )?,
            );
            partitions
                .entry(partition_key)
                .or_default()
                .push((i, order));
        }

        // Resolve frame spec once
        let (frame_units, start_bound, end_bound) = resolve_frame(self, &spec)?;
        let is_agg =
            aggregate_name(&name) && !(matches!(name.as_str(), "min" | "max") && args.len() > 1);
        let ignore_nulls = matches!(f.null_treatment, Some(ast::NullTreatment::IgnoreNulls));

        let mut results = vec![Value::Null; rows.len()];
        for mut candidates in partitions.into_values() {
            let m = candidates.len();
            // Validate compatible types per ORDER BY column within the partition.
            for col in 0..spec.order_by.len() {
                let mut first = None;
                for (_, values) in &candidates {
                    if values[col] != Value::Null {
                        if let Some(fval) = first {
                            compare(fval, &values[col])?;
                        } else {
                            first = Some(&values[col]);
                        }
                    }
                }
            }
            opendb_common::sort_with_cancellation(
                &mut candidates,
                |(ai, a), (bi, b)| {
                    for ((a, b), o) in a.iter().zip(b).zip(&spec.order_by) {
                        let desc = matches!(o.options.sort, Some(ast::OrderBySort::Desc));
                        let nulls = o.options.nulls_first.unwrap_or(!desc);
                        let c = order_value(a, b, desc, nulls);
                        if !c.is_eq() {
                            return c;
                        }
                    }
                    ai.cmp(bi)
                },
                &self.budget.cancellation,
            )?;

            // Compute peer groups for sorted partition
            let mut peer_groups: Vec<(usize, usize)> = Vec::new();
            let mut peer_start = vec![0usize; m];
            let mut peer_end = vec![0usize; m];
            let mut group_id_of = vec![0usize; m];
            let mut g_start = 0usize;
            for pos in 1..=m {
                let same_peer = pos < m
                    && !spec.order_by.is_empty()
                    && candidates[g_start]
                        .1
                        .iter()
                        .zip(&candidates[pos].1)
                        .all(|(a, b)| order_value(a, b, false, true).is_eq());
                let all_peers = spec.order_by.is_empty() && pos < m;
                if !same_peer && !all_peers {
                    let gid = peer_groups.len();
                    peer_groups.push((g_start, pos));
                    for k in g_start..pos {
                        peer_start[k] = g_start;
                        peer_end[k] = pos;
                        group_id_of[k] = gid;
                    }
                    g_start = pos;
                }
            }

            if !is_agg {
                self.compute_builtin_window_partition(
                    &name,
                    args,
                    ignore_nulls,
                    ctx,
                    rows,
                    &candidates,
                    &peer_groups,
                    &peer_start,
                    &peer_end,
                    &group_id_of,
                    &spec,
                    frame_units,
                    &start_bound,
                    &end_bound,
                    &mut results,
                )?;
            } else {
                // Pre-evaluate filter + aggregate inputs across sorted partition once.
                let mut part_vals: Vec<Option<Value>> = Vec::with_capacity(m);
                let mut extra_vals: Vec<Option<Value>> = if args.len() >= 2 {
                    Vec::with_capacity(m)
                } else {
                    Vec::new()
                };
                for &(orig_i, _) in &candidates {
                    self.budget.step()?;
                    let c = row_eval_for_pos(ctx, rows, &rows[orig_i], orig_i);
                    if let Some(filter) = &f.filter
                        && truth(&self.eval(filter, &c)?)? != Some(true)
                    {
                        part_vals.push(None);
                        if !extra_vals.is_empty() || args.len() >= 2 {
                            extra_vals.push(None);
                        }
                        continue;
                    }
                    let val = if matches!(
                        args.first(),
                        Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard))
                    ) {
                        Value::Integer(1)
                    } else {
                        self.eval(
                            arg_expr(args.first().ok_or_else(|| {
                                Error::Invalid("window aggregate argument count".into())
                            })?)?,
                            &c,
                        )?
                    };
                    part_vals.push(Some(val));
                    if args.len() >= 2 {
                        let ev = self.eval(arg_expr(&args[1])?, &c)?;
                        extra_vals.push(Some(ev));
                    }
                }

                // Evaluate secondary constant params if needed (e.g. STRING_AGG separator, PERCENTILE p)
                let _ = clauses;
                let frames = compute_frames(
                    &candidates,
                    &peer_groups,
                    &peer_start,
                    &peer_end,
                    &group_id_of,
                    &spec,
                    frame_units,
                    &start_bound,
                    &end_bound,
                )?;

                for (pos, (fs, fe)) in frames.into_iter().enumerate() {
                    self.budget.step()?;
                    let orig_i = candidates[pos].0;
                    let mut slice_vals = Vec::new();
                    let mut slice_extra = Vec::new();
                    let mut seen = if distinct { Some(HashSet::new()) } else { None };
                    for k in fs..fe {
                        if let Some(v) = &part_vals[k] {
                            if let Some(s) = &mut seen {
                                let kv = key(std::slice::from_ref(v))?;
                                if !s.insert(kv) {
                                    continue;
                                }
                            }
                            slice_vals.push(v.clone());
                            if args.len() >= 2
                                && let Some(ev) = &extra_vals[k]
                            {
                                slice_extra.push(ev.clone());
                            }
                        }
                    }
                    results[orig_i] = if args.len() >= 2 {
                        super::expr::aggregate_with_extra(&name, &slice_vals, &slice_extra, None)?
                    } else {
                        aggregate(&name, &slice_vals)?
                    };
                }
            }
        }

        let value = results[ctx.position].clone();
        let charge = charges.remove(0);
        self.windows.insert(
            cache_key,
            WindowCache {
                _rows: rows.clone(),
                values: results,
                _charge: charge,
            },
        );
        Ok(value)
    }

    #[allow(clippy::too_many_arguments)]
    fn compute_builtin_window_partition(
        &mut self,
        name: &str,
        args: &[ast::FunctionArg],
        ignore_nulls: bool,
        ctx: &Eval,
        rows: &[Row],
        candidates: &[(usize, Vec<Value>)],
        peer_groups: &[(usize, usize)],
        peer_start: &[usize],
        peer_end: &[usize],
        group_id_of: &[usize],
        spec: &ast::WindowSpec,
        frame_units: ast::WindowFrameUnits,
        start_bound: &ResolvedFrameBound,
        end_bound: &ResolvedFrameBound,
        results: &mut [Value],
    ) -> Result<()> {
        let m = candidates.len();
        match name {
            "row_number" => {
                for (pos, &(orig_i, _)) in candidates.iter().enumerate() {
                    results[orig_i] = Value::Integer((pos + 1) as i64);
                }
            }
            "rank" => {
                for (pos, &(orig_i, _)) in candidates.iter().enumerate() {
                    results[orig_i] = Value::Integer((peer_start[pos] + 1) as i64);
                }
            }
            "dense_rank" => {
                for (pos, &(orig_i, _)) in candidates.iter().enumerate() {
                    results[orig_i] = Value::Integer((group_id_of[pos] + 1) as i64);
                }
            }
            "percent_rank" => {
                for (pos, &(orig_i, _)) in candidates.iter().enumerate() {
                    let v = if m <= 1 {
                        0.0
                    } else {
                        peer_start[pos] as f64 / (m - 1) as f64
                    };
                    results[orig_i] = Value::Float(v);
                }
            }
            "cume_dist" => {
                for (pos, &(orig_i, _)) in candidates.iter().enumerate() {
                    results[orig_i] = Value::Float(peer_end[pos] as f64 / m as f64);
                }
            }
            "ntile" => {
                let buckets_expr = arg_expr(&args[0])?;
                let mut part_n: Option<i64> = None;
                for (pos, &(orig_i, _)) in candidates.iter().enumerate() {
                    let c = row_eval_for_pos(ctx, rows, &rows[orig_i], orig_i);
                    let b = match self.eval(buckets_expr, &c)? {
                        Value::Null => None,
                        Value::Integer(n) if n > 0 => Some(n),
                        _ => {
                            return Err(Error::Invalid(
                                "NTILE argument must be positive integer".into(),
                            ));
                        }
                    };
                    if pos == 0 {
                        part_n = b;
                    }
                    results[orig_i] = match b.or(part_n) {
                        None => Value::Null,
                        Some(n) => {
                            let n_usize = usize::try_from(n).unwrap_or(usize::MAX).max(1);
                            let base = m / n_usize;
                            let rem = m % n_usize;
                            let threshold = rem * (base + 1);
                            let bucket = if pos < threshold {
                                pos / (base + 1) + 1
                            } else {
                                rem + (pos - threshold) / base.max(1) + 1
                            };
                            Value::Integer(bucket as i64)
                        }
                    };
                }
            }
            "lag" | "lead" => {
                let is_lead = name == "lead";
                let val_expr = arg_expr(&args[0])?;
                let mut vals = Vec::with_capacity(m);
                for &(orig_i, _) in candidates {
                    self.budget.step()?;
                    let c = row_eval_for_pos(ctx, rows, &rows[orig_i], orig_i);
                    vals.push(self.eval(val_expr, &c)?);
                }
                for (pos, &(orig_i, _)) in candidates.iter().enumerate() {
                    self.budget.step()?;
                    let c = row_eval_for_pos(ctx, rows, &rows[orig_i], orig_i);
                    let offset = if let Some(off_arg) = args.get(1) {
                        match self.eval(arg_expr(off_arg)?, &c)? {
                            Value::Integer(n) if n >= 0 => usize::try_from(n).unwrap_or(usize::MAX),
                            Value::Null => {
                                results[orig_i] = Value::Null;
                                continue;
                            }
                            _ => {
                                return Err(Error::Invalid(
                                    "LAG/LEAD offset must be non-negative integer".into(),
                                ));
                            }
                        }
                    } else {
                        1
                    };
                    let default_val = if let Some(def_arg) = args.get(2) {
                        self.eval(arg_expr(def_arg)?, &c)?
                    } else {
                        Value::Null
                    };
                    let picked = if !ignore_nulls {
                        if is_lead {
                            pos.checked_add(offset)
                                .filter(|&idx| idx < m)
                                .map(|idx| vals[idx].clone())
                        } else {
                            pos.checked_sub(offset).map(|idx| vals[idx].clone())
                        }
                    } else if offset == 0 {
                        Some(vals[pos].clone())
                    } else {
                        let mut remaining = offset;
                        let mut found = None;
                        if is_lead {
                            for item in vals.iter().skip(pos + 1) {
                                if *item != Value::Null {
                                    remaining -= 1;
                                    if remaining == 0 {
                                        found = Some(item.clone());
                                        break;
                                    }
                                }
                            }
                        } else {
                            for item in vals[..pos].iter().rev() {
                                if *item != Value::Null {
                                    remaining -= 1;
                                    if remaining == 0 {
                                        found = Some(item.clone());
                                        break;
                                    }
                                }
                            }
                        }
                        found
                    };
                    results[orig_i] = picked.unwrap_or(default_val);
                }
            }
            "first_value" | "last_value" | "nth_value" => {
                let val_expr = arg_expr(&args[0])?;
                let mut vals = Vec::with_capacity(m);
                for &(orig_i, _) in candidates {
                    self.budget.step()?;
                    let c = row_eval_for_pos(ctx, rows, &rows[orig_i], orig_i);
                    vals.push(self.eval(val_expr, &c)?);
                }
                let frames = compute_frames(
                    candidates,
                    peer_groups,
                    peer_start,
                    peer_end,
                    group_id_of,
                    spec,
                    frame_units,
                    start_bound,
                    end_bound,
                )?;
                for (pos, (fs, fe)) in frames.into_iter().enumerate() {
                    self.budget.step()?;
                    let orig_i = candidates[pos].0;
                    let slice = &vals[fs..fe];
                    results[orig_i] = match name {
                        "first_value" => {
                            if ignore_nulls {
                                slice
                                    .iter()
                                    .find(|v| **v != Value::Null)
                                    .cloned()
                                    .unwrap_or(Value::Null)
                            } else {
                                slice.first().cloned().unwrap_or(Value::Null)
                            }
                        }
                        "last_value" => {
                            if ignore_nulls {
                                slice
                                    .iter()
                                    .rev()
                                    .find(|v| **v != Value::Null)
                                    .cloned()
                                    .unwrap_or(Value::Null)
                            } else {
                                slice.last().cloned().unwrap_or(Value::Null)
                            }
                        }
                        "nth_value" => {
                            let c = row_eval_for_pos(ctx, rows, &rows[orig_i], orig_i);
                            match self.eval(arg_expr(&args[1])?, &c)? {
                                Value::Null => Value::Null,
                                Value::Integer(n) if n > 0 => {
                                    let idx = usize::try_from(n - 1).unwrap_or(usize::MAX);
                                    if ignore_nulls {
                                        slice
                                            .iter()
                                            .filter(|v| **v != Value::Null)
                                            .nth(idx)
                                            .cloned()
                                            .unwrap_or(Value::Null)
                                    } else {
                                        slice.get(idx).cloned().unwrap_or(Value::Null)
                                    }
                                }
                                _ => {
                                    return Err(Error::Invalid(
                                        "NTH_VALUE position must be positive integer".into(),
                                    ));
                                }
                            }
                        }
                        _ => unreachable!(),
                    };
                }
            }
            _ => return unsupported("window function"),
        }
        Ok(())
    }
}

fn row_eval_for_pos(ctx: &Eval, rows: &[Row], row: &Row, pos: usize) -> Eval {
    if let Some(groups) = &ctx.window_groups {
        let mut e = Eval::new(ctx.fields.clone(), rows[pos].clone());
        e.group = Some(groups[pos].clone());
        e
    } else {
        Eval::new(ctx.fields.clone(), row.clone())
    }
}

fn validate_frame_spec<F: Fn(&ast::Expr) -> Result<()>>(
    units: &ast::WindowFrameUnits,
    start: &ast::WindowFrameBound,
    end: Option<&ast::WindowFrameBound>,
    order_by: &[ast::OrderByExpr],
    validate_child: F,
) -> Result<()> {
    let eff_end = end.unwrap_or(&ast::WindowFrameBound::CurrentRow);
    if matches!(start, ast::WindowFrameBound::Following(None))
        || matches!(eff_end, ast::WindowFrameBound::Preceding(None))
    {
        return Err(Error::Invalid("invalid window frame boundary".into()));
    }
    let has_range_offset = matches!(units, ast::WindowFrameUnits::Range)
        && (matches!(
            start,
            ast::WindowFrameBound::Preceding(Some(_)) | ast::WindowFrameBound::Following(Some(_))
        ) || matches!(
            eff_end,
            ast::WindowFrameBound::Preceding(Some(_)) | ast::WindowFrameBound::Following(Some(_))
        ));
    if has_range_offset && order_by.len() != 1 {
        return Err(Error::Invalid(
            "RANGE offset frame requires exactly one ORDER BY expression".into(),
        ));
    }
    for b in [Some(start), end].into_iter().flatten() {
        match b {
            ast::WindowFrameBound::Preceding(Some(e))
            | ast::WindowFrameBound::Following(Some(e)) => validate_child(e)?,
            _ => {}
        }
    }
    Ok(())
}

fn eval_frame_bound(
    engine: &mut Engine<'_>,
    b: &ast::WindowFrameBound,
    units: ast::WindowFrameUnits,
) -> Result<ResolvedFrameBound> {
    Ok(match b {
        ast::WindowFrameBound::CurrentRow => ResolvedFrameBound::CurrentRow,
        ast::WindowFrameBound::Preceding(None) => ResolvedFrameBound::UnboundedPreceding,
        ast::WindowFrameBound::Following(None) => ResolvedFrameBound::UnboundedFollowing,
        ast::WindowFrameBound::Preceding(Some(e)) => {
            let ctx = Eval::new(Arc::new(vec![]), engine.budget.row(vec![])?);
            let v = engine.eval(e, &ctx)?;
            check_nonneg_offset(&v, units)?;
            ResolvedFrameBound::Preceding(Some(v))
        }
        ast::WindowFrameBound::Following(Some(e)) => {
            let ctx = Eval::new(Arc::new(vec![]), engine.budget.row(vec![])?);
            let v = engine.eval(e, &ctx)?;
            check_nonneg_offset(&v, units)?;
            ResolvedFrameBound::Following(Some(v))
        }
    })
}

fn check_nonneg_offset(v: &Value, units: ast::WindowFrameUnits) -> Result<()> {
    match units {
        ast::WindowFrameUnits::Rows | ast::WindowFrameUnits::Groups => match v {
            Value::Integer(n) if *n >= 0 => Ok(()),
            _ => Err(Error::Invalid(
                "ROWS/GROUPS frame offset must be non-negative integer".into(),
            )),
        },
        ast::WindowFrameUnits::Range => match v {
            Value::Integer(n) if *n >= 0 => Ok(()),
            Value::Float(f) if f.is_finite() && *f >= 0.0 => Ok(()),
            _ => Err(Error::Invalid(
                "RANGE frame offset must be non-negative number".into(),
            )),
        },
    }
}

fn resolve_frame(
    engine: &mut Engine<'_>,
    spec: &ast::WindowSpec,
) -> Result<(
    ast::WindowFrameUnits,
    ResolvedFrameBound,
    ResolvedFrameBound,
)> {
    if let Some(frame) = &spec.window_frame {
        let s = eval_frame_bound(engine, &frame.start_bound, frame.units)?;
        let e = if let Some(end) = &frame.end_bound {
            eval_frame_bound(engine, end, frame.units)?
        } else {
            ResolvedFrameBound::CurrentRow
        };
        Ok((frame.units, s, e))
    } else if !spec.order_by.is_empty() {
        Ok((
            ast::WindowFrameUnits::Range,
            ResolvedFrameBound::UnboundedPreceding,
            ResolvedFrameBound::CurrentRow,
        ))
    } else {
        Ok((
            ast::WindowFrameUnits::Rows,
            ResolvedFrameBound::UnboundedPreceding,
            ResolvedFrameBound::UnboundedFollowing,
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn compute_frames(
    candidates: &[(usize, Vec<Value>)],
    peer_groups: &[(usize, usize)],
    peer_start: &[usize],
    peer_end: &[usize],
    group_id_of: &[usize],
    spec: &ast::WindowSpec,
    units: ast::WindowFrameUnits,
    start_bound: &ResolvedFrameBound,
    end_bound: &ResolvedFrameBound,
) -> Result<Vec<(usize, usize)>> {
    let m = candidates.len();
    let mut out = Vec::with_capacity(m);
    match units {
        ast::WindowFrameUnits::Rows => {
            for pos in 0..m {
                let lo = match start_bound {
                    ResolvedFrameBound::UnboundedPreceding => 0isize,
                    ResolvedFrameBound::Preceding(Some(Value::Integer(n))) => {
                        pos as isize - isize::try_from(*n).unwrap_or(isize::MAX / 2)
                    }
                    ResolvedFrameBound::CurrentRow => pos as isize,
                    ResolvedFrameBound::Following(Some(Value::Integer(n))) => {
                        pos as isize + isize::try_from(*n).unwrap_or(isize::MAX / 2)
                    }
                    _ => return Err(Error::Invalid("invalid ROWS frame bound".into())),
                };
                let hi = match end_bound {
                    ResolvedFrameBound::UnboundedFollowing => (m as isize) - 1,
                    ResolvedFrameBound::Preceding(Some(Value::Integer(n))) => {
                        pos as isize - isize::try_from(*n).unwrap_or(isize::MAX / 2)
                    }
                    ResolvedFrameBound::CurrentRow => pos as isize,
                    ResolvedFrameBound::Following(Some(Value::Integer(n))) => {
                        pos as isize + isize::try_from(*n).unwrap_or(isize::MAX / 2)
                    }
                    _ => return Err(Error::Invalid("invalid ROWS frame bound".into())),
                };
                let fs = lo.max(0) as usize;
                let fe = (hi + 1).clamp(0, m as isize) as usize;
                out.push(if fs < fe { (fs, fe) } else { (0, 0) });
            }
        }
        ast::WindowFrameUnits::Groups => {
            let g_count = peer_groups.len() as isize;
            for &gid in group_id_of.iter().take(m) {
                let g = gid as isize;
                let sg = match start_bound {
                    ResolvedFrameBound::UnboundedPreceding => 0isize,
                    ResolvedFrameBound::Preceding(Some(Value::Integer(n))) => {
                        g - isize::try_from(*n).unwrap_or(isize::MAX / 2)
                    }
                    ResolvedFrameBound::CurrentRow => g,
                    ResolvedFrameBound::Following(Some(Value::Integer(n))) => {
                        g + isize::try_from(*n).unwrap_or(isize::MAX / 2)
                    }
                    _ => return Err(Error::Invalid("invalid GROUPS frame bound".into())),
                };
                let eg = match end_bound {
                    ResolvedFrameBound::UnboundedFollowing => g_count - 1,
                    ResolvedFrameBound::Preceding(Some(Value::Integer(n))) => {
                        g - isize::try_from(*n).unwrap_or(isize::MAX / 2)
                    }
                    ResolvedFrameBound::CurrentRow => g,
                    ResolvedFrameBound::Following(Some(Value::Integer(n))) => {
                        g + isize::try_from(*n).unwrap_or(isize::MAX / 2)
                    }
                    _ => return Err(Error::Invalid("invalid GROUPS frame bound".into())),
                };
                if eg < 0 || sg >= g_count || sg > eg {
                    out.push((0, 0));
                } else {
                    let s = peer_groups[sg.max(0) as usize].0;
                    let e = peer_groups[eg.min(g_count - 1) as usize].1;
                    out.push(if s < e { (s, e) } else { (0, 0) });
                }
            }
        }
        ast::WindowFrameUnits::Range => {
            let has_offset = matches!(
                start_bound,
                ResolvedFrameBound::Preceding(Some(_)) | ResolvedFrameBound::Following(Some(_))
            ) || matches!(
                end_bound,
                ResolvedFrameBound::Preceding(Some(_)) | ResolvedFrameBound::Following(Some(_))
            );
            if !has_offset {
                for pos in 0..m {
                    let fs = match start_bound {
                        ResolvedFrameBound::UnboundedPreceding => 0,
                        ResolvedFrameBound::CurrentRow => peer_start[pos],
                        _ => return Err(Error::Invalid("invalid RANGE frame bound".into())),
                    };
                    let fe = match end_bound {
                        ResolvedFrameBound::UnboundedFollowing => m,
                        ResolvedFrameBound::CurrentRow => peer_end[pos],
                        _ => return Err(Error::Invalid("invalid RANGE frame bound".into())),
                    };
                    out.push(if fs < fe { (fs, fe) } else { (0, 0) });
                }
            } else {
                // Single ORDER BY numeric range offset
                if spec.order_by.len() != 1 {
                    return Err(Error::Invalid(
                        "RANGE offset frame requires a single ORDER BY expression".into(),
                    ));
                }
                let desc = matches!(spec.order_by[0].options.sort, Some(ast::OrderBySort::Desc));
                let mut null_first_end = 0usize;
                while null_first_end < m && candidates[null_first_end].1[0] == Value::Null {
                    null_first_end += 1;
                }
                let mut null_last_start = m;
                while null_last_start > null_first_end
                    && candidates[null_last_start - 1].1[0] == Value::Null
                {
                    null_last_start -= 1;
                }
                let nn_start = null_first_end;
                let nn_end = null_last_start;

                out.resize(m, (0, 0));
                out[..nn_start].fill((0, nn_start));
                out[nn_end..m].fill((nn_end, m));

                // Verify numeric values
                for row in &candidates[nn_start..nn_end] {
                    as_range_num(&row.1[0])?;
                }

                // Two-pointer sweep across sorted non-null slice [nn_start..nn_end]
                let mut lo_ptr = nn_start;
                let mut hi_ptr = nn_start;
                for pos in nn_start..nn_end {
                    let cur = &candidates[pos].1[0];
                    while lo_ptr < nn_end
                        && !range_meets_start(&candidates[lo_ptr].1[0], cur, desc, start_bound)?
                    {
                        lo_ptr += 1;
                    }
                    while hi_ptr < nn_end
                        && range_meets_end(&candidates[hi_ptr].1[0], cur, desc, end_bound)?
                    {
                        hi_ptr += 1;
                    }
                    out[pos] = if lo_ptr < hi_ptr {
                        (lo_ptr, hi_ptr)
                    } else {
                        (0, 0)
                    };
                }
            }
        }
    }
    Ok(out)
}

#[derive(Clone, Copy)]
enum RangeNum {
    Int(i128),
    Float(f64),
}

fn as_range_num(v: &Value) -> Result<RangeNum> {
    match v {
        Value::Integer(i) => Ok(RangeNum::Int(*i as i128)),
        Value::Float(f) if f.is_finite() => Ok(RangeNum::Float(*f)),
        _ => Err(Error::Invalid(
            "RANGE offset requires numeric ORDER BY value".into(),
        )),
    }
}

fn cmp_range_num(a: RangeNum, b: RangeNum) -> Cmp {
    match (a, b) {
        (RangeNum::Int(a), RangeNum::Int(b)) => a.cmp(&b),
        (RangeNum::Int(a), RangeNum::Float(b)) => (a as f64).total_cmp(&b),
        (RangeNum::Float(a), RangeNum::Int(b)) => a.total_cmp(&(b as f64)),
        (RangeNum::Float(a), RangeNum::Float(b)) => a.total_cmp(&b),
    }
}

fn add_offset(base: RangeNum, delta: RangeNum, sign: i128) -> RangeNum {
    match (base, delta) {
        (RangeNum::Int(b), RangeNum::Int(d)) => RangeNum::Int(b + sign * d),
        (RangeNum::Int(b), RangeNum::Float(d)) => RangeNum::Float(b as f64 + (sign as f64) * d),
        (RangeNum::Float(b), RangeNum::Int(d)) => RangeNum::Float(b + (sign as f64) * (d as f64)),
        (RangeNum::Float(b), RangeNum::Float(d)) => RangeNum::Float(b + (sign as f64) * d),
    }
}

fn range_meets_start(
    cand: &Value,
    cur: &Value,
    desc: bool,
    bound: &ResolvedFrameBound,
) -> Result<bool> {
    let c = as_range_num(cand)?;
    let v = as_range_num(cur)?;
    Ok(match bound {
        ResolvedFrameBound::UnboundedPreceding => true,
        ResolvedFrameBound::CurrentRow => {
            let cmp = cmp_range_num(c, v);
            if desc {
                cmp != Cmp::Greater
            } else {
                cmp != Cmp::Less
            }
        }
        ResolvedFrameBound::Preceding(Some(off)) => {
            let d = as_range_num(off)?;
            if desc {
                // Preceding in DESC means larger values (<= cur + d)
                cmp_range_num(c, add_offset(v, d, 1)) != Cmp::Greater
            } else {
                // Preceding in ASC means >= cur - d
                cmp_range_num(c, add_offset(v, d, -1)) != Cmp::Less
            }
        }
        ResolvedFrameBound::Following(Some(off)) => {
            let d = as_range_num(off)?;
            if desc {
                // Following in DESC means smaller values (<= cur - d)
                cmp_range_num(c, add_offset(v, d, -1)) != Cmp::Greater
            } else {
                // Following in ASC means >= cur + d
                cmp_range_num(c, add_offset(v, d, 1)) != Cmp::Less
            }
        }
        _ => return Err(Error::Invalid("invalid RANGE start bound".into())),
    })
}

fn range_meets_end(
    cand: &Value,
    cur: &Value,
    desc: bool,
    bound: &ResolvedFrameBound,
) -> Result<bool> {
    let c = as_range_num(cand)?;
    let v = as_range_num(cur)?;
    Ok(match bound {
        ResolvedFrameBound::UnboundedFollowing => true,
        ResolvedFrameBound::CurrentRow => {
            let cmp = cmp_range_num(c, v);
            if desc {
                cmp != Cmp::Less
            } else {
                cmp != Cmp::Greater
            }
        }
        ResolvedFrameBound::Preceding(Some(off)) => {
            let d = as_range_num(off)?;
            if desc {
                cmp_range_num(c, add_offset(v, d, 1)) != Cmp::Less
            } else {
                cmp_range_num(c, add_offset(v, d, -1)) != Cmp::Greater
            }
        }
        ResolvedFrameBound::Following(Some(off)) => {
            let d = as_range_num(off)?;
            if desc {
                cmp_range_num(c, add_offset(v, d, -1)) != Cmp::Less
            } else {
                cmp_range_num(c, add_offset(v, d, 1)) != Cmp::Greater
            }
        }
        _ => return Err(Error::Invalid("invalid RANGE end bound".into())),
    })
}
