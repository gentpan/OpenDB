use super::expr::{compare, from_json, has_aggregate, json_type, key, truth};
use super::*;
use std::{
    cmp::Ordering as Cmp,
    collections::{BTreeMap, HashSet},
};

struct SelectContexts {
    fields: Arc<Vec<Field>>,
    rows: Vec<Eval>,
    distinct_on: Option<Vec<Vec<u8>>>,
    named_windows: HashMap<String, ast::WindowSpec>,
}
impl Engine<'_> {
    pub(super) fn empty_eval(&self) -> Result<Eval> {
        Ok(Eval::new(Arc::new(vec![]), self.budget.row(vec![])?))
    }
    pub(super) fn query(&mut self, q: &ast::Query) -> Result<Relation> {
        self.budget.step()?;
        if self.depth >= 32 {
            return Err(Error::Invalid("relational query nesting limit".into()));
        }
        self.depth += 1;
        let old_ctes = self.ctes.clone();
        let old_named = self.named_windows.clone();
        let previous_projection = self.source_projection.take();
        self.source_projection = opendb_sql::referenced_columns(&q.to_string());
        let result = self.query_inner(q);
        self.source_projection = previous_projection;
        self.ctes = old_ctes;
        self.named_windows = old_named;
        self.depth -= 1;
        result
    }
    fn query_inner(&mut self, q: &ast::Query) -> Result<Relation> {
        if q.fetch.is_some()
            || !q.locks.is_empty()
            || q.for_clause.is_some()
            || q.settings.is_some()
            || q.format_clause.is_some()
            || !q.pipe_operators.is_empty()
        {
            return unsupported("query modifier");
        }
        if let Some(with) = &q.with {
            let mut names = HashSet::new();
            for cte in &with.cte_tables {
                let name = ident(&cte.alias.name);
                if !names.insert(name.clone()) {
                    return Err(Error::Invalid("duplicate CTE name".into()));
                }
                let relation = if with.recursive
                    && cte.query.with.is_none()
                    && let ast::SetExpr::SetOperation {
                        left,
                        op: ast::SetOperator::Union,
                        set_quantifier,
                        right,
                    } = cte.query.body.as_ref()
                {
                    if !matches!(
                        set_quantifier,
                        ast::SetQuantifier::All
                            | ast::SetQuantifier::Distinct
                            | ast::SetQuantifier::None
                    ) {
                        return unsupported("set quantifier");
                    }
                    let union_all = matches!(set_quantifier, ast::SetQuantifier::All);
                    let base = self.set(left)?.aliased(&name, &cte.alias.columns)?;
                    let mut seen = HashSet::new();
                    let mut acc_rows = Vec::new();
                    let mut working_rows = Vec::new();
                    let mut cte_charges = Vec::new();
                    for row in base.rows {
                        self.budget.step()?;
                        if !union_all {
                            let k = key(&row.values)?;
                            if !seen.insert(k.clone()) {
                                continue;
                            }
                            cte_charges.push(self.budget.charge(k.len().saturating_add(64))?);
                        }
                        acc_rows.push(row.clone());
                        working_rows.push(row);
                    }
                    let mut working = Relation {
                        fields: base.fields.clone(),
                        rows: working_rows,
                    };
                    let mut iter = 0usize;
                    while !working.rows.is_empty() {
                        iter += 1;
                        if iter > 10_000 {
                            return Err(Error::Invalid(
                                "recursive CTE iteration limit exceeded".into(),
                            ));
                        }
                        self.budget.step()?;
                        self.ctes.insert(name.clone(), working);
                        let step = self.set(right)?;
                        if step.fields.len() != base.fields.len() {
                            return Err(Error::Invalid("UNION column count mismatch".into()));
                        }
                        let mut next_rows = Vec::new();
                        for row in step.rows {
                            self.budget.step()?;
                            if !union_all {
                                let k = key(&row.values)?;
                                if !seen.insert(k.clone()) {
                                    continue;
                                }
                                cte_charges.push(self.budget.charge(k.len().saturating_add(64))?);
                            }
                            if acc_rows.len() >= self.budget.options.max_buffered_rows {
                                return Err(Error::Invalid(
                                    "relational result row limit exceeded".into(),
                                ));
                            }
                            acc_rows.push(row.clone());
                            next_rows.push(row);
                        }
                        working = Relation {
                            fields: base.fields.clone(),
                            rows: next_rows,
                        };
                    }
                    let rel = Relation {
                        fields: base.fields,
                        rows: acc_rows,
                    };
                    self.apply_order_distinct_limit(
                        rel,
                        None,
                        cte.query.order_by.as_ref(),
                        cte.query.limit_clause.as_ref(),
                    )?
                } else {
                    self.query(&cte.query)?.aliased(&name, &cte.alias.columns)?
                };
                self.ctes.insert(name, relation);
            }
        }
        let (relation, contexts) = match q.body.as_ref() {
            ast::SetExpr::Select(s) => self.select(s)?,
            body => (self.set(body)?, None),
        };
        if let Some(c) = &contexts {
            for (k, v) in &c.named_windows {
                self.named_windows.insert(k.clone(), v.clone());
            }
        }
        let relation = self.apply_order_distinct_limit(
            relation,
            contexts.as_ref(),
            q.order_by.as_ref(),
            q.limit_clause.as_ref(),
        )?;
        if self.spill.is_none() && relation.rows.len() > self.budget.options.max_buffered_rows {
            return Err(Error::Invalid(
                "relational result row limit exceeded".into(),
            ));
        }
        Ok(relation)
    }

    fn apply_order_distinct_limit(
        &mut self,
        mut relation: Relation,
        contexts: Option<&SelectContexts>,
        order_by: Option<&ast::OrderBy>,
        limit_clause: Option<&ast::LimitClause>,
    ) -> Result<Relation> {
        let distinct_on = contexts.and_then(|c| c.distinct_on.as_ref());
        if let Some(order) = order_by {
            if order.interpolate.is_some() {
                return unsupported("ORDER BY INTERPOLATE");
            }
            let sort_specs: Vec<(bool, bool)> = match &order.kind {
                ast::OrderByKind::All(opts) => {
                    if matches!(opts.sort, Some(ast::OrderBySort::Using(_))) {
                        return unsupported("ORDER BY modifier");
                    }
                    let desc = matches!(opts.sort, Some(ast::OrderBySort::Desc));
                    let nulls = opts.nulls_first.unwrap_or(!desc);
                    vec![(desc, nulls); relation.fields.len()]
                }
                ast::OrderByKind::Expressions(items) => {
                    for item in items {
                        if item.with_fill.is_some()
                            || matches!(item.options.sort, Some(ast::OrderBySort::Using(_)))
                        {
                            return unsupported("ORDER BY modifier");
                        }
                        if let ast::Expr::Value(v) = &item.expr
                            && let ast::Value::Number(n, false) = &v.value
                        {
                            if n.parse::<usize>()
                                .ok()
                                .filter(|n| *n > 0 && *n <= relation.fields.len())
                                .is_none()
                            {
                                return Err(Error::Invalid("ORDER BY position".into()));
                            }
                        } else if let Err(e) = self.validate_expr(&item.expr, &relation.fields, &[])
                        {
                            if matches!(&e, Error::Invalid(m) if m.starts_with("unknown SQL column"))
                            {
                                if let Some(ctx) = contexts {
                                    self.validate_expr(&item.expr, &ctx.fields, &[])?;
                                } else {
                                    return Err(e);
                                }
                            } else {
                                return Err(e);
                            }
                        }
                    }
                    items
                        .iter()
                        .map(|item| {
                            let desc = matches!(item.options.sort, Some(ast::OrderBySort::Desc));
                            (desc, item.options.nulls_first.unwrap_or(!desc))
                        })
                        .collect()
                }
            };

            if let Some(spill_opts) = self.spill.clone() {
                let mut sorter = super::spill::ExternalSorter::new(
                    sort_specs,
                    self.budget.options.memory_budget,
                    spill_opts,
                    self.budget.cancellation.clone(),
                )?;
                let mut rows_in = std::mem::take(&mut relation.rows);
                match &order.kind {
                    ast::OrderByKind::All(_) => {
                        for (i, row) in rows_in.drain(..).enumerate() {
                            sorter.push(i, row.values.clone(), row.values.clone())?;
                        }
                    }
                    ast::OrderByKind::Expressions(items) => {
                        for (i, row) in rows_in.drain(..).enumerate() {
                            let keys =
                                self.eval_order_items(items, &relation.fields, contexts, i, &row)?;
                            sorter.push(i, keys, row.values.clone())?;
                        }
                    }
                }
                let sorted = sorter.finish()?;
                if let Some(d_keys) = distinct_on {
                    let mut seen = HashSet::new();
                    let mut rows = Vec::new();
                    for (orig_i, vals) in sorted {
                        if seen.insert(d_keys[orig_i].clone()) {
                            rows.push(self.budget.row(vals)?);
                        }
                    }
                    relation.rows = rows;
                } else {
                    let mut rows = Vec::with_capacity(sorted.len());
                    for (_, vals) in sorted {
                        rows.push(self.budget.row(vals)?);
                    }
                    relation.rows = rows;
                }
            } else {
                let mut order_charges = Vec::new();
                let mut decorated: Vec<(usize, Row, Vec<Value>)> =
                    Vec::with_capacity(relation.rows.len());
                match &order.kind {
                    ast::OrderByKind::All(_) => {
                        for (i, row) in relation.rows.iter().enumerate() {
                            order_charges.push(self.budget.charge(64)?);
                            decorated.push((i, row.clone(), row.values.clone()));
                        }
                    }
                    ast::OrderByKind::Expressions(items) => {
                        for (i, row) in relation.rows.iter().enumerate() {
                            let values =
                                self.eval_order_items(items, &relation.fields, contexts, i, row)?;
                            order_charges.push(self.budget.charge(
                                64usize.saturating_add(super::expr::value_bytes(&values)),
                            )?);
                            decorated.push((i, row.clone(), values));
                        }
                    }
                }
                for column in 0..sort_specs.len() {
                    let mut first = None;
                    for (_, _, v) in &decorated {
                        if v[column] != Value::Null {
                            if let Some(old) = first {
                                compare(old, &v[column])?;
                            } else {
                                first = Some(&v[column]);
                            }
                        }
                    }
                }
                let token = self.budget.cancellation.clone();
                opendb_common::sort_with_cancellation(
                    &mut decorated,
                    |(_, _, ak), (_, _, bk)| {
                        for ((a, b), &(desc, nulls)) in ak.iter().zip(bk).zip(&sort_specs) {
                            let c = order_value(a, b, desc, nulls);
                            if !c.is_eq() {
                                return c;
                            }
                        }
                        Cmp::Equal
                    },
                    &token,
                )?;
                if let Some(d_keys) = distinct_on {
                    let mut seen = HashSet::new();
                    let mut rows = Vec::new();
                    for (orig_i, row, _) in decorated {
                        if seen.insert(d_keys[orig_i].clone()) {
                            rows.push(row);
                        }
                    }
                    relation.rows = rows;
                } else {
                    relation.rows = decorated.into_iter().map(|(_, row, _)| row).collect();
                }
            }
        } else if let Some(d_keys) = distinct_on {
            let mut seen = HashSet::new();
            let mut rows = Vec::new();
            for (i, row) in relation.rows.into_iter().enumerate() {
                if seen.insert(d_keys[i].clone()) {
                    rows.push(row);
                }
            }
            relation.rows = rows;
        }
        let mut offset = 0;
        let mut limit = None;
        if let Some(l) = limit_clause {
            let ctx = self.empty_eval()?;
            match l {
                ast::LimitClause::LimitOffset {
                    limit: l,
                    offset: o,
                    limit_by,
                } if limit_by.is_empty() => {
                    if let Some(e) = l {
                        limit = Some(self.pagination(e, &ctx)?)
                    }
                    if let Some(o) = o {
                        offset = self.pagination(&o.value, &ctx)?
                    }
                }
                ast::LimitClause::OffsetCommaLimit {
                    offset: o,
                    limit: l,
                } => {
                    offset = self.pagination(o, &ctx)?;
                    limit = Some(self.pagination(l, &ctx)?)
                }
                _ => return unsupported("LIMIT clause"),
            }
        }
        if offset > 0 || limit.is_some() {
            relation.rows = relation
                .rows
                .into_iter()
                .skip(offset)
                .take(limit.unwrap_or(usize::MAX))
                .collect();
        }
        Ok(relation)
    }
    fn pagination(&mut self, e: &ast::Expr, ctx: &Eval) -> Result<usize> {
        match self.eval(e, ctx)? {
            Value::Integer(n) if n >= 0 => {
                usize::try_from(n).map_err(|_| Error::Invalid("pagination range".into()))
            }
            _ => Err(Error::Invalid(
                "pagination requires a nonnegative integer".into(),
            )),
        }
    }
    fn set(&mut self, s: &ast::SetExpr) -> Result<Relation> {
        match s {
            ast::SetExpr::Select(s) => Ok(self.select(s)?.0),
            ast::SetExpr::Query(q) => self.query(q),
            ast::SetExpr::SetOperation {
                left,
                op,
                set_quantifier,
                right,
            } => {
                if !matches!(
                    set_quantifier,
                    ast::SetQuantifier::All
                        | ast::SetQuantifier::Distinct
                        | ast::SetQuantifier::None
                ) {
                    return unsupported("set quantifier");
                }
                let is_all = matches!(set_quantifier, ast::SetQuantifier::All);
                let mut a = self.set(left)?;
                let b = self.set(right)?;
                if a.fields.len() != b.fields.len() {
                    return Err(Error::Invalid("set operation column count mismatch".into()));
                }
                let mut set_charges = Vec::new();
                match op {
                    ast::SetOperator::Union => {
                        a.rows.extend(b.rows);
                        if !is_all {
                            let mut seen = HashSet::new();
                            let mut rows = Vec::new();
                            for row in a.rows {
                                self.budget.step()?;
                                let k = key(&row.values)?;
                                if seen.insert(k.clone()) {
                                    set_charges
                                        .push(self.budget.charge(k.len().saturating_add(64))?);
                                    rows.push(row);
                                }
                            }
                            a.rows = rows;
                        }
                        Ok(a)
                    }
                    ast::SetOperator::Intersect
                    | ast::SetOperator::Except
                    | ast::SetOperator::Minus => {
                        let mut b_counts: HashMap<Vec<u8>, usize> = HashMap::new();
                        for row in b.rows {
                            self.budget.step()?;
                            let k = key(&row.values)?;
                            if !b_counts.contains_key(&k) {
                                set_charges.push(self.budget.charge(k.len().saturating_add(64))?);
                            }
                            *b_counts.entry(k).or_insert(0) += 1;
                        }
                        let mut seen = HashSet::new();
                        let mut rows = Vec::new();
                        let is_intersect = matches!(op, ast::SetOperator::Intersect);
                        for row in a.rows {
                            self.budget.step()?;
                            let k = key(&row.values)?;
                            if is_intersect {
                                if is_all {
                                    if let Some(cnt) = b_counts.get_mut(&k)
                                        && *cnt > 0
                                    {
                                        *cnt -= 1;
                                        rows.push(row);
                                    }
                                } else if b_counts.contains_key(&k) && seen.insert(k.clone()) {
                                    set_charges
                                        .push(self.budget.charge(k.len().saturating_add(64))?);
                                    rows.push(row);
                                }
                            } else if is_all {
                                if let Some(cnt) = b_counts.get_mut(&k)
                                    && *cnt > 0
                                {
                                    *cnt -= 1;
                                    continue;
                                }
                                rows.push(row);
                            } else if !b_counts.contains_key(&k) && seen.insert(k.clone()) {
                                set_charges.push(self.budget.charge(k.len().saturating_add(64))?);
                                rows.push(row);
                            }
                        }
                        a.rows = rows;
                        Ok(a)
                    }
                }
            }
            ast::SetExpr::Values(v) => {
                let ctx = self.empty_eval()?;
                let mut rows = vec![];
                let mut width = None;
                for expressions in &v.rows {
                    if width.is_some_and(|n| n != expressions.len()) {
                        return Err(Error::Invalid("VALUES row width mismatch".into()));
                    }
                    width = Some(expressions.len());
                    let mut values = vec![];
                    for expr in expressions.iter() {
                        values.push(self.eval(expr, &ctx)?)
                    }
                    rows.push(self.budget.row(values)?)
                }
                let fields = (0..width.unwrap_or(0))
                    .map(|i| Field {
                        qualifier: None,
                        name: format!("column{}", i + 1),
                        data_type: rows
                            .iter()
                            .find_map(|r| r.values[i].data_type())
                            .unwrap_or(DataType::Integer),
                        nullable: true,
                    })
                    .collect();
                Ok(Relation {
                    fields: Arc::new(fields),
                    rows,
                })
            }
            _ => unsupported("set expression"),
        }
    }
    fn select(&mut self, s: &ast::Select) -> Result<(Relation, Option<SelectContexts>)> {
        let previous = self.source_filter.take();
        let prev_named = self.named_windows.clone();
        self.source_filter = self.source_filter(s);
        let result = self.select_inner(s);
        self.source_filter = previous;
        self.named_windows = prev_named;
        result
    }
    fn select_inner(&mut self, s: &ast::Select) -> Result<(Relation, Option<SelectContexts>)> {
        if !s.optimizer_hints.is_empty()
            || s.select_modifiers.is_some()
            || s.top.is_some()
            || s.exclude.is_some()
            || s.into.is_some()
            || !s.lateral_views.is_empty()
            || s.prewhere.is_some()
            || !s.connect_by.is_empty()
            || !s.cluster_by.is_empty()
            || !s.distribute_by.is_empty()
            || !s.sort_by.is_empty()
            || s.value_table_mode.is_some()
            || s.flavor != ast::SelectFlavor::Standard
        {
            return unsupported("SELECT modifier");
        }
        let mut local_named = HashMap::new();
        for ast::NamedWindowDefinition(name_id, wexpr) in &s.named_window {
            let wname = ident(name_id);
            let spec = match wexpr {
                ast::NamedWindowExpr::WindowSpec(ws) => {
                    self.resolve_window_spec(&ast::WindowType::WindowSpec(ws.clone()))?
                }
                ast::NamedWindowExpr::NamedWindow(ref_id) => {
                    self.resolve_window_spec(&ast::WindowType::NamedWindow(ref_id.clone()))?
                }
            };
            self.named_windows.insert(wname.clone(), spec.clone());
            local_named.insert(wname, spec);
        }

        let identity = self.budget.row(vec![])?;
        let mut source = Relation {
            fields: Arc::new(vec![]),
            rows: vec![identity],
        };
        for table in &s.from {
            source = self.cross_source(source, table)?;
        }
        if let Some(filter) = &s.selection {
            self.validate_expr(filter, &source.fields, &[])?;
            if has_aggregate(filter) {
                return Err(Error::Invalid("aggregate in WHERE".into()));
            }
            if super::window::has_window(filter) {
                return Err(Error::Invalid("window function in WHERE".into()));
            }
            let mut rows = vec![];
            for row in source.rows {
                let ctx = Eval::new(source.fields.clone(), row.clone());
                if truth(&self.eval(filter, &ctx)?)? == Some(true) {
                    rows.push(row)
                }
            }
            source.rows = rows;
        }
        let projection = expand_projection(&s.projection, &source.fields)?;
        for (e, _) in &projection {
            self.validate_expr(e, &source.fields, &[])?;
        }
        let aliases = projection
            .iter()
            .map(|(_, name)| name.clone())
            .collect::<Vec<_>>();
        if let Some(e) = &s.having {
            self.validate_expr(e, &source.fields, &aliases)?;
            if super::window::has_window(e) {
                return Err(Error::Invalid("window function in HAVING".into()));
            }
        }
        if let Some(q) = &s.qualify {
            self.validate_expr(q, &source.fields, &aliases)?;
        }
        let distinct_on_exprs = match &s.distinct {
            Some(ast::Distinct::On(exprs)) => {
                if exprs.is_empty() {
                    return Err(Error::Invalid("empty DISTINCT ON expression list".into()));
                }
                for e in exprs {
                    self.validate_expr(e, &source.fields, &aliases)?;
                }
                Some(exprs.as_slice())
            }
            _ => None,
        };
        let mut groups = vec![];
        match &s.group_by {
            ast::GroupByExpr::Expressions(group_exprs, modifiers) => {
                if !modifiers.is_empty() {
                    return unsupported("GROUP BY modifiers");
                }
                for expr in group_exprs {
                    let e = resolve_group(expr, &projection, &source.fields)?;
                    self.validate_expr(&e, &source.fields, &[])?;
                    groups.push(e);
                }
            }
            ast::GroupByExpr::All(modifiers) => {
                if !modifiers.is_empty() {
                    return unsupported("GROUP BY modifiers");
                }
                for (e, _) in &projection {
                    if !has_aggregate(e) && !super::window::has_window(e) {
                        self.validate_expr(e, &source.fields, &[])?;
                        groups.push(e.clone());
                    }
                }
            }
        }
        let grouped = !groups.is_empty()
            || projection.iter().any(|(e, _)| has_aggregate(e))
            || s.having.as_ref().is_some_and(has_aggregate)
            || s.qualify.as_ref().is_some_and(has_aggregate);
        if s.having.is_some() && !grouped {
            return Err(Error::Invalid(
                "HAVING requires grouping or aggregation".into(),
            ));
        }
        let has_window_exprs = projection.iter().any(|(e, _)| super::window::has_window(e))
            || s.qualify.as_ref().is_some_and(super::window::has_window);
        let mut contexts = vec![];
        let mut state_charges = vec![];
        let mut output = vec![];
        let mut retained = vec![];
        let mut distinct_on_keys = distinct_on_exprs.map(|_| Vec::new());
        let distinct = matches!(s.distinct, Some(ast::Distinct::Distinct));
        let mut preprojected_output = false;

        if grouped {
            let use_spill_group = !groups.is_empty()
                && self.spill.is_some()
                && self
                    .budget
                    .exceeds_memory_budget(source.rows.len().saturating_mul(64));
            if use_spill_group {
                let spill_opts = self.spill.clone().expect("spill checked");
                let mut part = super::spill::HashPartitioner::new(
                    spill_opts,
                    self.budget.cancellation.clone(),
                )?;
                let src_rows = std::mem::take(&mut source.rows);
                for row in src_rows {
                    let ctx = Eval::new(source.fields.clone(), row.clone());
                    let mut values = Vec::with_capacity(groups.len());
                    for e in &groups {
                        values.push(self.eval(e, &ctx)?);
                    }
                    let group_key = key(&values)?;
                    part.push(&group_key, &row.values)?;
                }
                part.flush()?;

                if !has_window_exprs && !distinct && distinct_on_exprs.is_none() {
                    preprojected_output = true;
                    for p in 0..part.num_partitions() {
                        let entries = part.drain_partition(p)?;
                        if entries.is_empty() {
                            continue;
                        }
                        let mut grouped_rows: BTreeMap<Vec<u8>, Vec<Row>> = BTreeMap::new();
                        for (gk, vals) in entries {
                            grouped_rows
                                .entry(gk)
                                .or_default()
                                .push(self.budget.row(vals)?);
                        }
                        for rows in grouped_rows.into_values() {
                            let row = rows[0].clone();
                            let mut ctx = Eval::new(source.fields.clone(), row);
                            ctx.group = Some(Arc::new(rows));
                            if let Some(having) = &s.having {
                                for (e, name) in &projection {
                                    let val = self.eval(e, &ctx)?;
                                    ctx.aliases.insert(name.clone(), val);
                                }
                                if truth(&self.eval(having, &ctx)?)? != Some(true) {
                                    continue;
                                }
                            }
                            let mut values = Vec::with_capacity(projection.len());
                            for (e, _) in &projection {
                                values.push(self.eval(e, &ctx)?);
                            }
                            for ((_, name), value) in projection.iter().zip(&values) {
                                ctx.aliases.insert(name.clone(), value.clone());
                            }
                            if let Some(qualify) = &s.qualify
                                && truth(&self.eval(qualify, &ctx)?)? != Some(true)
                            {
                                continue;
                            }
                            output.push(self.budget.row(values)?);
                            ctx.group = None;
                            retained.push(ctx);
                        }
                    }
                } else {
                    for p in 0..part.num_partitions() {
                        let entries = part.drain_partition(p)?;
                        if entries.is_empty() {
                            continue;
                        }
                        let mut grouped_rows: BTreeMap<Vec<u8>, Vec<Row>> = BTreeMap::new();
                        for (gk, vals) in entries {
                            grouped_rows
                                .entry(gk)
                                .or_default()
                                .push(self.budget.row(vals)?);
                        }
                        for rows in grouped_rows.into_values() {
                            let row = rows[0].clone();
                            let mut ctx = Eval::new(source.fields.clone(), row);
                            ctx.group = Some(Arc::new(rows));
                            contexts.push(ctx);
                        }
                    }
                }
            } else {
                let mut grouped_rows: BTreeMap<Vec<u8>, Vec<Row>> = BTreeMap::new();
                if groups.is_empty() {
                    grouped_rows.insert(vec![], source.rows.clone());
                } else {
                    for row in &source.rows {
                        let ctx = Eval::new(source.fields.clone(), row.clone());
                        let mut values = vec![];
                        for e in &groups {
                            values.push(self.eval(e, &ctx)?)
                        }
                        let group_key = key(&values)?;
                        state_charges.push(self.budget.charge(group_key.len().saturating_add(64))?);
                        grouped_rows.entry(group_key).or_default().push(row.clone());
                    }
                }
                for rows in grouped_rows.into_values() {
                    let row = if let Some(row) = rows.first() {
                        row.clone()
                    } else {
                        self.budget.row(vec![Value::Null; source.fields.len()])?
                    };
                    let mut ctx = Eval::new(source.fields.clone(), row);
                    ctx.group = Some(Arc::new(rows));
                    state_charges.push(self.budget.charge(160)?);
                    contexts.push(ctx);
                }
            }

            if !preprojected_output {
                if let Some(having) = &s.having {
                    let mut kept = Vec::new();
                    for mut ctx in contexts {
                        for (e, name) in &projection {
                            if !super::window::has_window(e) {
                                let val = self.eval(e, &ctx)?;
                                ctx.aliases.insert(name.clone(), val);
                            }
                        }
                        if truth(&self.eval(having, &ctx)?)? == Some(true) {
                            kept.push(ctx);
                        }
                    }
                    contexts = kept;
                }
                let win_rows = Arc::new(contexts.iter().map(|c| c.row.clone()).collect::<Vec<_>>());
                let win_groups = Arc::new(
                    contexts
                        .iter()
                        .map(|c| c.group.clone().expect("grouped rows"))
                        .collect::<Vec<_>>(),
                );
                for (i, ctx) in contexts.iter_mut().enumerate() {
                    ctx.window = Some(win_rows.clone());
                    ctx.window_groups = Some(win_groups.clone());
                    ctx.position = i;
                }
            }
        } else {
            let window = Arc::new(source.rows.clone());
            for (i, row) in source.rows.iter().enumerate() {
                let mut ctx = Eval::new(source.fields.clone(), row.clone());
                ctx.window = Some(window.clone());
                ctx.position = i;
                state_charges.push(self.budget.charge(160)?);
                contexts.push(ctx);
            }
        }
        if !preprojected_output {
            if distinct
                && self.spill.is_some()
                && self
                    .budget
                    .exceeds_memory_budget(contexts.len().saturating_mul(64))
            {
                let spill_opts = self.spill.clone().expect("spill checked");
                let mut part = super::spill::HashPartitioner::new(
                    spill_opts,
                    self.budget.cancellation.clone(),
                )?;
                let mut src_contexts = Vec::with_capacity(contexts.len());
                for (orig_idx, mut ctx) in contexts.into_iter().enumerate() {
                    let mut values = Vec::with_capacity(projection.len());
                    for (e, _) in &projection {
                        values.push(self.eval(e, &ctx)?);
                    }
                    for ((_, name), value) in projection.iter().zip(&values) {
                        ctx.aliases.insert(name.clone(), value.clone());
                    }
                    if let Some(qualify) = &s.qualify
                        && truth(&self.eval(qualify, &ctx)?)? != Some(true)
                    {
                        src_contexts.push(ctx);
                        continue;
                    }
                    let dk = key(&values)?;
                    let mut rec = Vec::with_capacity(1 + values.len());
                    rec.push(Value::Integer(orig_idx as i64));
                    rec.extend(values);
                    part.push(&dk, &rec)?;
                    src_contexts.push(ctx);
                }
                part.flush()?;
                let mut unique = Vec::new();
                for p in 0..part.num_partitions() {
                    let entries = part.drain_partition(p)?;
                    let mut seen = HashSet::with_capacity(entries.len());
                    for (dk, mut rec) in entries {
                        if seen.insert(dk) {
                            let row = rec.split_off(1);
                            let orig_idx = match rec[0] {
                                Value::Integer(v) if v >= 0 => v as usize,
                                _ => {
                                    return Err(Error::Corrupt(
                                        "corrupt distinct spill record index".into(),
                                    ));
                                }
                            };
                            unique.push((orig_idx, row));
                        }
                    }
                }
                opendb_common::sort_with_cancellation(
                    &mut unique,
                    |a, b| a.0.cmp(&b.0),
                    &self.budget.cancellation,
                )?;
                let mut opt_contexts: Vec<Option<Eval>> =
                    src_contexts.into_iter().map(Some).collect();
                for (orig_idx, values) in unique {
                    output.push(self.budget.row(values)?);
                    if let Some(ctx) = opt_contexts[orig_idx].take() {
                        retained.push(ctx);
                    }
                }
            } else {
                let mut seen = HashSet::new();
                for mut ctx in contexts {
                    let mut values = vec![];
                    for (e, _) in &projection {
                        values.push(self.eval(e, &ctx)?)
                    }
                    for ((_, name), value) in projection.iter().zip(&values) {
                        ctx.aliases.insert(name.clone(), value.clone());
                    }
                    if let Some(qualify) = &s.qualify
                        && truth(&self.eval(qualify, &ctx)?)? != Some(true)
                    {
                        continue;
                    }
                    if distinct {
                        let k = key(&values)?;
                        if seen.contains(&k) {
                            continue;
                        }
                        state_charges.push(self.budget.charge(k.len().saturating_add(64))?);
                        seen.insert(k);
                    }
                    if let (Some(exprs), Some(keys_out)) =
                        (distinct_on_exprs, &mut distinct_on_keys)
                    {
                        let mut d_vals = Vec::with_capacity(exprs.len());
                        for e in exprs {
                            d_vals.push(self.eval(e, &ctx)?);
                        }
                        let dk = key(&d_vals)?;
                        state_charges.push(self.budget.charge(dk.len().saturating_add(32))?);
                        keys_out.push(dk);
                    }
                    output.push(self.budget.row(values)?);
                    retained.push(ctx);
                }
            }
        }
        let fields = projection
            .iter()
            .enumerate()
            .map(|(i, (expr, name))| Field {
                qualifier: None,
                name: name.clone(),
                data_type: output
                    .iter()
                    .find_map(|r| r.values[i].data_type())
                    .unwrap_or_else(|| infer_type(expr, &source.fields)),
                nullable: true,
            })
            .collect();
        Ok((
            Relation {
                fields: Arc::new(fields),
                rows: output,
            },
            Some(SelectContexts {
                fields: source.fields,
                rows: retained,
                distinct_on: distinct_on_keys,
                named_windows: local_named,
            }),
        ))
    }
    fn cross_source(&mut self, left: Relation, table: &ast::TableWithJoins) -> Result<Relation> {
        let mut fields = None;
        let mut rows = vec![];
        if left.rows.is_empty() {
            let ctx = Eval::new(
                left.fields.clone(),
                self.budget.row(vec![Value::Null; left.fields.len()])?,
            );
            let right = self.table_with_joins(table, &ctx)?;
            let mut f = left.fields.as_ref().clone();
            f.extend(right.fields.iter().cloned());
            return Ok(Relation {
                fields: Arc::new(f),
                rows,
            });
        }
        for left_row in &left.rows {
            let ctx = Eval::new(left.fields.clone(), left_row.clone());
            let right = self.table_with_joins(table, &ctx)?;
            if fields.is_none() {
                let mut f = left.fields.as_ref().clone();
                f.extend(right.fields.iter().cloned());
                fields = Some(Arc::new(f));
            }
            for right_row in right.rows {
                let mut values = left_row.values.clone();
                values.extend(right_row.values.iter().cloned());
                rows.push(self.budget.row(values)?);
            }
        }
        Ok(Relation {
            fields: fields.unwrap_or(left.fields),
            rows,
        })
    }
    pub(super) fn factor(&mut self, f: &ast::TableFactor, ctx: &Eval) -> Result<Relation> {
        let (relation, alias) = match f {
            ast::TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_directives,
                inheritance,
            } => {
                if !with_hints.is_empty()
                    || version.is_some()
                    || *with_ordinality
                    || !partitions.is_empty()
                    || json_path.is_some()
                    || sample.is_some()
                    || !index_directives.is_empty()
                    || inheritance.is_some()
                {
                    return unsupported("table modifier");
                }
                let relation = if args.is_none()
                    && let [ast::ObjectNamePart::Identifier(id)] = name.0.as_slice()
                    && id.quote_style == Some('\'')
                {
                    self.external_file_relation(
                        &id.value,
                        crate::io_formats::FormatOptions::default(),
                    )?
                } else if args.is_none()
                    && let [
                        ast::ObjectNamePart::Identifier(schema_id),
                        ast::ObjectNamePart::Identifier(tbl_id),
                    ] = name.0.as_slice()
                {
                    let schema = ident(schema_id);
                    let tbl = ident(tbl_id);
                    if schema == "main" {
                        self.resolve_local_table(&tbl, alias)?
                    } else if self.db.attached.contains_key(&schema) {
                        self.attached_table(&schema, &tbl)?
                    } else {
                        return Err(Error::Invalid(format!(
                            "unknown attached database '{schema}'"
                        )));
                    }
                } else {
                    let name = object(name)?;
                    if let Some(args) = args {
                        if args.settings.is_some() {
                            return unsupported("table function settings");
                        }
                        self.table_function(&name, &args.args, ctx)?
                    } else {
                        self.resolve_local_table(&name, alias)?
                    }
                };
                (relation, alias)
            }
            ast::TableFactor::Derived {
                lateral,
                subquery,
                alias,
                sample: None,
            } => {
                if *lateral {
                    self.outer.push(ctx.clone())
                }
                let result = self.query(subquery);
                if *lateral {
                    self.outer.pop();
                }
                (result?, alias)
            }
            ast::TableFactor::Function {
                lateral: _,
                name,
                args,
                with_ordinality: false,
                alias,
            } => (self.table_function(&object(name)?, args, ctx)?, alias),
            _ => return unsupported("table source"),
        };
        if let Some(alias) = alias {
            if alias.at.is_some() || alias.columns.iter().any(|c| c.data_type.is_some()) {
                return unsupported("typed/AT table alias");
            }
            relation.aliased(&ident(&alias.name), &alias.columns)
        } else {
            Ok(relation)
        }
    }
    fn resolve_local_table(
        &mut self,
        name: &str,
        alias: &Option<ast::TableAlias>,
    ) -> Result<Relation> {
        if let Some(cte) = self.ctes.get(name) {
            return Ok(cte.clone());
        }
        if let Some((_, explicit_cols, view_sql)) = self.find_view(name)? {
            if self.view_stack.iter().any(|v| v == name) {
                return Err(Error::Invalid(format!("recursive view cycle on {name}")));
            }
            if self.view_stack.len() >= 32 {
                return Err(Error::Invalid("view nesting limit".into()));
            }
            let (s, _) = opendb_sql::relational_syntax(&view_sql)?;
            let ast::Statement::Query(q) = *s else {
                return Err(Error::Corrupt("view SQL must be a query".into()));
            };
            self.view_stack.push(name.to_string());
            let rel = self.query(&q);
            self.view_stack.pop();
            let mut rel = rel?;
            let mut flds = rel.fields.as_ref().clone();
            for (i, f) in flds.iter_mut().enumerate() {
                f.qualifier = Some(name.to_string());
                if let Some(col_name) = explicit_cols.get(i) {
                    f.name = col_name.clone();
                }
            }
            rel.fields = Arc::new(flds);
            return Ok(rel);
        }
        let previous = if alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
            Some(self.source_projection.take())
        } else {
            None
        };
        let relation = self.native_table(name);
        if let Some(previous) = previous {
            self.source_projection = previous;
        }
        relation
    }

    fn attached_table(&mut self, schema: &str, table: &str) -> Result<Relation> {
        let data = self
            .db
            .read_attached_table(schema, table, self.describing)?;
        let mut rel = self.table_data_to_relation(data)?;
        let fields = rel
            .fields
            .iter()
            .cloned()
            .map(|mut f| {
                f.qualifier = Some(table.to_string());
                f
            })
            .collect();
        rel.fields = Arc::new(fields);
        Ok(rel)
    }

    pub(super) fn native_table(&mut self, name: &str) -> Result<Relation> {
        if name.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved SQL schema name".into()));
        }
        let filter = self
            .source_filter
            .as_ref()
            .filter(|(table, _)| table == name)
            .map(|(_, filter)| filter.clone());
        let cache_key = format!("{name}:{filter:?}:{:?}", self.source_projection);
        if let Some(cached) = self.tables.get(&cache_key) {
            return Ok(cached.clone());
        }
        let table = self.db.active_catalog().table(name)?.clone();
        let mut selected = table
            .schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| {
                self.source_projection
                    .as_ref()
                    .is_none_or(|names| names.contains(&c.name.to_lowercase()))
            })
            .map(|(i, _)| i)
            .collect::<Vec<_>>();
        if selected.is_empty() {
            selected.push(0);
        }
        let fields = selected
            .iter()
            .map(|i| &table.schema.columns[*i])
            .map(|c| Field {
                qualifier: Some(name.into()),
                name: c.name.clone(),
                data_type: c.data_type,
                nullable: c.nullable,
            })
            .collect();
        if self.describing {
            return Ok(Relation {
                fields: Arc::new(fields),
                rows: vec![],
            });
        }
        let mut query = crate::Query::new(name);
        query.filter = filter;
        query.select = selected
            .iter()
            .map(|i| crate::SelectItem::Column {
                name: table.schema.columns[*i].name.clone(),
                alias: None,
            })
            .collect();
        let mut rows = vec![];
        let mut stream = self.db.query_stream(
            &query,
            &[],
            crate::StreamOptions {
                query: self.budget.options,
                cancellation: self.budget.cancellation.clone(),
                ..Default::default()
            },
        )?;
        while let Some(batch) = stream.next_batch()? {
            for row in batch {
                rows.push(self.budget.row(row)?);
            }
        }
        drop(stream);
        let relation = Relation {
            fields: Arc::new(fields),
            rows,
        };
        self.tables.insert(cache_key, relation.clone());
        Ok(relation)
    }
    fn table_function(
        &mut self,
        name: &str,
        args: &[ast::FunctionArg],
        ctx: &Eval,
    ) -> Result<Relation> {
        if let Some(relation) = self.catalog_function(name, args, ctx)? {
            return Ok(relation);
        }
        if name == "fts_search" {
            return self.fts_search_function(args);
        }
        if name == "read_sqlite" {
            return self.read_sqlite_function(args);
        }
        if matches!(
            name,
            "read_csv" | "read_csv_auto" | "read_json" | "read_ndjson" | "read_parquet"
        ) {
            return self.io_table_function(name, args);
        }
        if name != "json_each" || args.len() != 1 {
            return unsupported("table function");
        }
        let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) = &args[0] else {
            return unsupported("table function argument");
        };
        self.validate_expr(expr, &ctx.fields, &[])?;
        let value = self.eval(expr, ctx)?;
        let mut rows = vec![];
        if value != Value::Null {
            let json: serde_json::Value = serde_json::from_str(&super::expr::text(&value))
                .map_err(|_| Error::Invalid("malformed JSON".into()))?;
            let items = match json {
                serde_json::Value::Object(o) => o
                    .into_iter()
                    .map(|(k, v)| (Value::Text(k), v))
                    .collect::<Vec<_>>(),
                serde_json::Value::Array(a) => a
                    .into_iter()
                    .enumerate()
                    .map(|(i, v)| (Value::Integer(i as i64), v))
                    .collect(),
                v => vec![(Value::Null, v)],
            };
            for (k, v) in items {
                let atom = if v.is_array() || v.is_object() {
                    Value::Null
                } else {
                    from_json(&v)
                };
                rows.push(self.budget.row(vec![
                    k,
                    from_json(&v),
                    Value::Text(json_type(&v).into()),
                    atom,
                ])?);
            }
        }
        let fields = [
            ("key", DataType::Text),
            ("value", DataType::Text),
            ("type", DataType::Text),
            ("atom", DataType::Text),
        ]
        .into_iter()
        .map(|(name, ty)| Field {
            qualifier: Some("json_each".into()),
            name: name.into(),
            data_type: ty,
            nullable: true,
        })
        .collect();
        Ok(Relation {
            fields: Arc::new(fields),
            rows,
        })
    }

    fn io_table_function(&mut self, fn_name: &str, args: &[ast::FunctionArg]) -> Result<Relation> {
        use crate::io_formats::{FileFormat, FormatOptions};
        let mut path: Option<String> = None;
        let mut opts = FormatOptions {
            format: match fn_name {
                "read_csv" | "read_csv_auto" => Some(FileFormat::Csv),
                "read_json" => Some(FileFormat::Json),
                "read_ndjson" => Some(FileFormat::Ndjson),
                "read_parquet" => Some(FileFormat::Parquet),
                _ => None,
            },
            ..Default::default()
        };
        let empty = self.empty_eval()?;
        for arg in args {
            match super::expr::parse_fn_arg(arg)? {
                super::expr::ParsedFnArg::Positional(e) => {
                    if path.is_none() {
                        let Value::Text(p) = self.eval(e, &empty)? else {
                            return Err(Error::Invalid(format!(
                                "{fn_name} expects text file path"
                            )));
                        };
                        path = Some(p);
                    } else if let Value::Boolean(b) = self.eval(e, &empty)? {
                        opts.header = Some(b);
                    } else {
                        return Err(Error::Invalid(format!(
                            "unexpected positional argument in {fn_name}"
                        )));
                    }
                }
                super::expr::ParsedFnArg::Named(key, e) => {
                    let val = self.eval(e, &empty)?;
                    match key.as_str() {
                        "header" => {
                            let Value::Boolean(b) = val else {
                                return Err(Error::Invalid(
                                    "header option requires boolean".into(),
                                ));
                            };
                            opts.header = Some(b);
                        }
                        "delim" | "delimiter" | "sep" => {
                            let Value::Text(s) = val else {
                                return Err(Error::Invalid(
                                    "delimiter option requires text".into(),
                                ));
                            };
                            let mut chars = s.chars();
                            let ch = chars
                                .next()
                                .ok_or_else(|| Error::Invalid("empty delimiter".into()))?;
                            if chars.next().is_some() {
                                return Err(Error::Invalid(
                                    "delimiter must be one character".into(),
                                ));
                            }
                            opts.delimiter = Some(ch);
                        }
                        "quote" => {
                            let Value::Text(s) = val else {
                                return Err(Error::Invalid("quote option requires text".into()));
                            };
                            let mut chars = s.chars();
                            let ch = chars
                                .next()
                                .ok_or_else(|| Error::Invalid("empty quote char".into()))?;
                            if chars.next().is_some() {
                                return Err(Error::Invalid("quote must be one character".into()));
                            }
                            opts.quote = Some(ch);
                        }
                        "nullstr" | "null_str" => {
                            let Value::Text(s) = val else {
                                return Err(Error::Invalid("nullstr option requires text".into()));
                            };
                            opts.null_str = Some(s);
                        }
                        "auto_detect" => {
                            if let Value::Boolean(true) = val {
                                opts.header = None;
                            }
                        }
                        _ => return unsupported(&format!("{fn_name} option '{key}'")),
                    }
                }
            }
        }
        let path =
            path.ok_or_else(|| Error::Invalid(format!("{fn_name} requires path argument")))?;
        if fn_name == "read_csv_auto" && opts.header.is_none() {
            opts.header = None;
        }
        self.external_file_relation(&path, opts)
    }

    fn read_sqlite_function(&mut self, args: &[ast::FunctionArg]) -> Result<Relation> {
        if args.len() != 2 {
            return Err(Error::Invalid(
                "read_sqlite expects (path, table_name)".into(),
            ));
        }
        let empty = self.empty_eval()?;
        let Value::Text(path) = self.eval(super::expr::arg_expr(&args[0])?, &empty)? else {
            return Err(Error::Invalid("read_sqlite path must be text".into()));
        };
        let Value::Text(table_name) = self.eval(super::expr::arg_expr(&args[1])?, &empty)? else {
            return Err(Error::Invalid("read_sqlite table name must be text".into()));
        };
        let data =
            crate::io_formats::sqlite::read_sqlite_table(std::path::Path::new(&path), &table_name)?;
        self.table_data_to_relation(data)
    }

    fn table_data_to_relation(&mut self, data: crate::io_formats::TableData) -> Result<Relation> {
        let fields: Vec<Field> = data
            .columns
            .into_iter()
            .map(|(name, data_type)| Field {
                qualifier: None,
                name,
                data_type,
                nullable: true,
            })
            .collect();
        if self.describing {
            return Ok(Relation {
                fields: Arc::new(fields),
                rows: Vec::new(),
            });
        }
        if self.spill.is_none() && data.rows.len() > self.budget.options.max_buffered_rows {
            return Err(Error::Invalid(
                "relational result row limit exceeded".into(),
            ));
        }
        let mut rows = Vec::with_capacity(data.rows.len());
        for raw in data.rows {
            self.budget.step()?;
            rows.push(self.budget.row(raw)?);
        }
        Ok(Relation {
            fields: Arc::new(fields),
            rows,
        })
    }

    fn external_file_relation(
        &mut self,
        pattern: &str,
        opts: crate::io_formats::FormatOptions,
    ) -> Result<Relation> {
        let data = crate::io_formats::read_file_or_glob(pattern, &opts)?;
        self.table_data_to_relation(data)
    }

    fn eval_order_items(
        &mut self,
        items: &[ast::OrderByExpr],
        fields: &Arc<Vec<Field>>,
        contexts: Option<&SelectContexts>,
        row_index: usize,
        row: &Row,
    ) -> Result<Vec<Value>> {
        let mut output = Eval::new(fields.clone(), row.clone());
        for (field, value) in fields.iter().zip(&row.values) {
            output.aliases.insert(field.name.clone(), value.clone());
        }
        let mut values = Vec::with_capacity(items.len());
        for item in items {
            let value = if let ast::Expr::Value(v) = &item.expr {
                if let ast::Value::Number(n, false) = &v.value {
                    let n = n
                        .parse::<usize>()
                        .ok()
                        .and_then(|n| n.checked_sub(1))
                        .filter(|n| *n < row.values.len())
                        .ok_or_else(|| Error::Invalid("ORDER BY position".into()))?;
                    row.values[n].clone()
                } else {
                    self.eval(&item.expr, &output)?
                }
            } else {
                match self.eval(&item.expr, &output) {
                    Ok(v) => v,
                    Err(Error::Invalid(message)) if message.starts_with("unknown SQL column") => {
                        let ctx = contexts
                            .and_then(|v| v.rows.get(row_index))
                            .ok_or(Error::Invalid(message))?;
                        self.eval(&item.expr, ctx)?
                    }
                    Err(e) => return Err(e),
                }
            };
            values.push(value);
        }
        Ok(values)
    }
}
pub(super) fn order_value(a: &Value, b: &Value, desc: bool, nulls_first: bool) -> Cmp {
    match (a, b) {
        (Value::Null, Value::Null) => Cmp::Equal,
        (Value::Null, _) => {
            if nulls_first {
                Cmp::Less
            } else {
                Cmp::Greater
            }
        }
        (_, Value::Null) => {
            if nulls_first {
                Cmp::Greater
            } else {
                Cmp::Less
            }
        }
        _ => {
            let c = compare(a, b).expect("sort types prevalidated");
            if desc { c.reverse() } else { c }
        }
    }
}
pub(super) fn expand_projection(
    items: &[ast::SelectItem],
    fields: &[Field],
) -> Result<Vec<(ast::Expr, String)>> {
    let mut out = vec![];
    for item in items {
        match item {
            ast::SelectItem::UnnamedExpr(e) => out.push((
                e.clone(),
                match e {
                    ast::Expr::Identifier(i) => ident(i),
                    ast::Expr::CompoundIdentifier(ids) => ids.last().map(ident).unwrap_or_default(),
                    _ => e.to_string(),
                },
            )),
            ast::SelectItem::ExprWithAlias { expr, alias } => {
                out.push((expr.clone(), ident(alias)))
            }
            ast::SelectItem::Wildcard(options) => {
                let excludes = extract_wildcard_excludes(options)?;
                for excl in &excludes {
                    if !fields.iter().any(|f| f.name == *excl) {
                        return Err(Error::Invalid(format!(
                            "EXCLUDE column '{excl}' not found in wildcard"
                        )));
                    }
                }
                for f in fields {
                    if !excludes.contains(&f.name) {
                        out.push((field_expr(f), f.name.clone()));
                    }
                }
            }
            ast::SelectItem::QualifiedWildcard(kind, options) => {
                let excludes = extract_wildcard_excludes(options)?;
                let ast::SelectItemQualifiedWildcardKind::ObjectName(name) = kind else {
                    return unsupported("qualified wildcard");
                };
                let qual = match name.0.as_slice() {
                    [ast::ObjectNamePart::Identifier(id)] => ident(id),
                    [
                        ast::ObjectNamePart::Identifier(_),
                        ast::ObjectNamePart::Identifier(tbl),
                    ] => ident(tbl),
                    _ => return unsupported("qualified wildcard"),
                };
                let matched: Vec<&Field> = fields
                    .iter()
                    .filter(|f| f.qualifier.as_deref() == Some(qual.as_str()))
                    .collect();
                if matched.is_empty() {
                    return Err(Error::Invalid("unknown wildcard qualifier".into()));
                }
                for excl in &excludes {
                    if !matched.iter().any(|f| f.name == *excl) {
                        return Err(Error::Invalid(format!(
                            "EXCLUDE column '{excl}' not found in '{qual}.*'"
                        )));
                    }
                }
                for f in matched {
                    if !excludes.contains(&f.name) {
                        out.push((field_expr(f), f.name.clone()));
                    }
                }
            }
            _ => return unsupported("projection"),
        }
    }
    if out.is_empty() {
        return Err(Error::Invalid("empty projection".into()));
    }
    Ok(out)
}
fn extract_wildcard_excludes(options: &ast::WildcardAdditionalOptions) -> Result<Vec<String>> {
    if options.opt_ilike.is_some()
        || options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
        || options.opt_alias.is_some()
    {
        return unsupported("wildcard option");
    }
    let Some(excl) = &options.opt_exclude else {
        return Ok(Vec::new());
    };
    let objs: &[ast::ObjectName] = match excl {
        ast::ExcludeSelectItem::Single(obj) => std::slice::from_ref(obj),
        ast::ExcludeSelectItem::Multiple(list) => list.as_slice(),
    };
    objs.iter()
        .map(|obj| match obj.0.as_slice() {
            [ast::ObjectNamePart::Identifier(id)] => Ok(ident(id)),
            [_, ast::ObjectNamePart::Identifier(id)] => Ok(ident(id)),
            _ => object(obj),
        })
        .collect()
}
fn field_expr(f: &Field) -> ast::Expr {
    if let Some(q) = &f.qualifier {
        ast::Expr::CompoundIdentifier(vec![
            ast::Ident::with_quote('"', q),
            ast::Ident::with_quote('"', &f.name),
        ])
    } else {
        ast::Expr::Identifier(ast::Ident::with_quote('"', &f.name))
    }
}
fn resolve_group(
    e: &ast::Expr,
    projection: &[(ast::Expr, String)],
    fields: &[Field],
) -> Result<ast::Expr> {
    if let ast::Expr::Value(v) = e
        && let ast::Value::Number(n, false) = &v.value
    {
        return n
            .parse::<usize>()
            .ok()
            .and_then(|n| n.checked_sub(1))
            .and_then(|n| projection.get(n))
            .map(|(e, _)| e.clone())
            .ok_or_else(|| Error::Invalid("GROUP BY position".into()));
    }
    if let ast::Expr::Identifier(id) = e {
        let name = ident(id);
        if !fields.iter().any(|f| f.name == name) {
            let matches = projection
                .iter()
                .filter(|(_, alias)| *alias == name)
                .collect::<Vec<_>>();
            if matches.len() > 1 {
                return Err(Error::Invalid("ambiguous GROUP BY alias".into()));
            }
            if let Some((expr, _)) = matches.first() {
                return Ok(expr.clone());
            }
        }
    }
    Ok(e.clone())
}
pub(super) fn infer_type(e: &ast::Expr, fields: &[Field]) -> DataType {
    match e {
        ast::Expr::Identifier(i) => fields
            .iter()
            .find(|f| f.name == ident(i))
            .map_or(DataType::Integer, |f| f.data_type),
        ast::Expr::CompoundIdentifier(ids) => fields
            .iter()
            .find(|f| ids.last().is_some_and(|i| f.name == ident(i)))
            .map_or(DataType::Integer, |f| f.data_type),
        ast::Expr::Value(v) => match v.value {
            ast::Value::SingleQuotedString(_) => DataType::Text,
            ast::Value::Number(ref s, _) if s.contains(['.', 'e', 'E']) => DataType::Float,
            _ => DataType::Integer,
        },
        ast::Expr::Function(f) => match object(&f.name).unwrap_or_default().as_str() {
            "avg" => DataType::Float,
            "coalesce" | "nullif" | "ifnull" | "min" | "max" => {
                if let ast::FunctionArguments::List(args) = &f.args {
                    args.args
                        .first()
                        .and_then(|a| {
                            if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) = a {
                                Some(infer_type(e, fields))
                            } else {
                                None
                            }
                        })
                        .unwrap_or(DataType::Integer)
                } else {
                    DataType::Integer
                }
            }
            "if" | "iif" => {
                if let ast::FunctionArguments::List(args) = &f.args {
                    args.args
                        .get(1)
                        .and_then(|a| {
                            if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) = a {
                                Some(infer_type(e, fields))
                            } else {
                                None
                            }
                        })
                        .unwrap_or(DataType::Integer)
                } else {
                    DataType::Integer
                }
            }
            "substr" | "substring" | "json_group_array" | "json_extract" | "lower" | "upper"
            | "trim" | "strftime" | "from_unixtime" => DataType::Text,
            "unix_timestamp" => DataType::Integer,
            _ => DataType::Integer,
        },
        _ => DataType::Integer,
    }
}
