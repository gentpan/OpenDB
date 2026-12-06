//! Hash join and nested-loop join execution for native relational queries.
use super::expr::{compare, has_aggregate, key, truth, value_bytes};
use super::*;
use std::collections::HashSet;

#[derive(Clone, Copy, PartialEq, Eq)]
enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    LeftSemi,
    RightSemi,
    LeftAnti,
    RightAnti,
}

impl JoinKind {
    fn left_outer(self) -> bool {
        matches!(self, Self::Left | Self::Full)
    }

    fn right_outer(self) -> bool {
        matches!(self, Self::Right | Self::Full)
    }

    fn is_semi_or_anti(self) -> bool {
        matches!(
            self,
            Self::LeftSemi | Self::RightSemi | Self::LeftAnti | Self::RightAnti
        )
    }
}

#[derive(Clone)]
enum SideExpr {
    Column(usize),
    Ast(Box<ast::Expr>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Const,
    Left,
    Right,
    Both,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TypeClass {
    Numeric,
    Text,
    Blob,
}

fn type_class(v: &Value) -> Option<TypeClass> {
    match v {
        Value::Null => None,
        Value::Integer(_) | Value::Float(_) | Value::Boolean(_) => Some(TypeClass::Numeric),
        Value::Text(_) => Some(TypeClass::Text),
        Value::Blob(_) => Some(TypeClass::Blob),
    }
}

struct OutputLayout {
    fields: Arc<Vec<Field>>,
    /// For `USING`/`NATURAL`: `(coalesced_left_indices, coalesced_right_indices, remaining_left, remaining_right)`.
    using: Option<UsingLayout>,
}

struct UsingLayout {
    pairs: Vec<(usize, usize)>,
    rem_left: Vec<usize>,
    rem_right: Vec<usize>,
}

impl Engine<'_> {
    pub(super) fn table_with_joins(
        &mut self,
        t: &ast::TableWithJoins,
        outer: &Eval,
    ) -> Result<Relation> {
        let mut left = self.factor(&t.relation, outer)?;
        for join in &t.joins {
            left = self.execute_single_join(left, join, outer)?;
        }
        Ok(left)
    }

    fn execute_single_join(
        &mut self,
        left: Relation,
        join: &ast::Join,
        outer: &Eval,
    ) -> Result<Relation> {
        let (kind, constraint) = match &join.join_operator {
            ast::JoinOperator::Join(c)
            | ast::JoinOperator::Inner(c)
            | ast::JoinOperator::CrossJoin(c)
            | ast::JoinOperator::StraightJoin(c) => (JoinKind::Inner, c),
            ast::JoinOperator::Left(c) | ast::JoinOperator::LeftOuter(c) => (JoinKind::Left, c),
            ast::JoinOperator::Right(c) | ast::JoinOperator::RightOuter(c) => (JoinKind::Right, c),
            ast::JoinOperator::FullOuter(c) => (JoinKind::Full, c),
            ast::JoinOperator::Semi(c) | ast::JoinOperator::LeftSemi(c) => (JoinKind::LeftSemi, c),
            ast::JoinOperator::RightSemi(c) => (JoinKind::RightSemi, c),
            ast::JoinOperator::Anti(c) | ast::JoinOperator::LeftAnti(c) => (JoinKind::LeftAnti, c),
            ast::JoinOperator::RightAnti(c) => (JoinKind::RightAnti, c),
            _ => return unsupported("JOIN type"),
        };

        if !join.global && is_lateral_factor(&join.relation) {
            return self.execute_lateral_join(left, join, kind, constraint);
        }

        let right = self.factor(&join.relation, outer)?;
        let (using_pairs, on_expr) = match constraint {
            ast::JoinConstraint::On(e) => (None, Some(e)),
            ast::JoinConstraint::None => (None, None),
            ast::JoinConstraint::Using(cols) => {
                let mut names = Vec::with_capacity(cols.len());
                for c in cols {
                    names.push(object(c)?);
                }
                (
                    Some(resolve_using_pairs(&left.fields, &right.fields, &names)?),
                    None,
                )
            }
            ast::JoinConstraint::Natural => {
                let names = natural_common_names(&left.fields, &right.fields)?;
                (
                    Some(resolve_using_pairs(&left.fields, &right.fields, &names)?),
                    None,
                )
            }
            _ => return unsupported("JOIN constraint"),
        };

        let mut joined_fields_vec = left.fields.as_ref().clone();
        for f in joined_fields_vec.iter_mut() {
            f.nullable |= kind.right_outer();
        }
        joined_fields_vec.extend(right.fields.iter().cloned().map(|mut f| {
            f.nullable |= kind.left_outer();
            f
        }));
        let joined_fields = Arc::new(joined_fields_vec);

        if let Some(e) = on_expr {
            self.validate_expr(e, &joined_fields, &[])?;
            if has_aggregate(e) {
                return Err(Error::Invalid("aggregate in JOIN ON".into()));
            }
        }

        let layout = build_output_layout(&left.fields, &right.fields, kind, using_pairs.as_deref());

        let mut equi_keys: Vec<(SideExpr, SideExpr)> = Vec::new();
        let mut residuals: Vec<ast::Expr> = Vec::new();
        if let Some(pairs) = &using_pairs {
            for &(li, ri) in pairs {
                equi_keys.push((SideExpr::Column(li), SideExpr::Column(ri)));
            }
        } else if let Some(e) = on_expr {
            let mut conjuncts = Vec::new();
            split_conjuncts(e, &mut conjuncts);
            for c in conjuncts {
                if let Some((le, re)) = extract_equi_pair(c, &left.fields, &right.fields) {
                    equi_keys.push((SideExpr::Ast(Box::new(le)), SideExpr::Ast(Box::new(re))));
                } else {
                    residuals.push(c.clone());
                }
            }
        }

        if left.rows.is_empty() && right.rows.is_empty() {
            return Ok(Relation {
                fields: layout.fields,
                rows: Vec::new(),
            });
        }

        let use_hash = !equi_keys.is_empty()
            && !left.rows.is_empty()
            && !right.rows.is_empty()
            && self.validate_equi_key_types(&equi_keys, &left, &right)?;

        let out_rows = if use_hash {
            self.hash_join_rows(
                &left,
                &right,
                kind,
                &joined_fields,
                &layout,
                &equi_keys,
                &residuals,
            )?
        } else {
            self.nested_loop_join_rows(
                &left,
                &right,
                kind,
                &joined_fields,
                &layout,
                on_expr,
                using_pairs.as_deref(),
            )?
        };

        Ok(Relation {
            fields: layout.fields,
            rows: out_rows,
        })
    }

    fn execute_lateral_join(
        &mut self,
        left: Relation,
        join: &ast::Join,
        kind: JoinKind,
        constraint: &ast::JoinConstraint,
    ) -> Result<Relation> {
        if !matches!(kind, JoinKind::Inner | JoinKind::Left) {
            return unsupported("LATERAL JOIN type");
        }
        let condition = match constraint {
            ast::JoinConstraint::On(e) => Some(e),
            ast::JoinConstraint::None => None,
            _ => return unsupported("JOIN constraint"),
        };
        let null_left = self.budget.row(vec![Value::Null; left.fields.len()])?;
        let base = Eval::new(
            left.fields.clone(),
            left.rows.first().cloned().unwrap_or(null_left),
        );
        let right_shape = self.factor(&join.relation, &base)?;
        if let Some(e) = condition {
            let mut fields = left.fields.as_ref().clone();
            fields.extend(right_shape.fields.iter().cloned());
            self.validate_expr(e, &fields, &[])?;
            if has_aggregate(e) {
                return Err(Error::Invalid("aggregate in JOIN ON".into()));
            }
        }
        let mut fields_vec = left.fields.as_ref().clone();
        fields_vec.extend(right_shape.fields.iter().cloned().map(|mut f| {
            f.nullable |= kind.left_outer();
            f
        }));
        let joined_fields = Arc::new(fields_vec);
        let mut output = Vec::new();
        for row in &left.rows {
            self.budget.step()?;
            let ctx = Eval::new(left.fields.clone(), row.clone());
            let right = self.factor(&join.relation, &ctx)?;
            let mut matched = false;
            for right_row in &right.rows {
                let mut values = row.values.clone();
                values.extend(right_row.values.iter().cloned());
                let row = self.budget.row(values)?;
                let eval = Eval::new(joined_fields.clone(), row.clone());
                if condition
                    .map(|e| self.eval(e, &eval).and_then(|v| truth(&v)))
                    .transpose()?
                    .flatten()
                    .unwrap_or(condition.is_none())
                {
                    output.push(row);
                    matched = true;
                }
            }
            if !matched && kind.left_outer() {
                let mut values = row.values.clone();
                values.extend(vec![Value::Null; right_shape.fields.len()]);
                output.push(self.budget.row(values)?);
            }
        }
        Ok(Relation {
            fields: joined_fields,
            rows: output,
        })
    }

    fn validate_equi_key_types(
        &mut self,
        equi_keys: &[(SideExpr, SideExpr)],
        left: &Relation,
        right: &Relation,
    ) -> Result<bool> {
        for (le, re) in equi_keys {
            let mut l_sample = None;
            for r in &left.rows {
                let ctx = Eval::new(left.fields.clone(), r.clone());
                let v = eval_side_expr(self, le, &ctx)?;
                if v != Value::Null {
                    l_sample = Some(v);
                    break;
                }
            }
            let mut r_sample = None;
            for r in &right.rows {
                let ctx = Eval::new(right.fields.clone(), r.clone());
                let v = eval_side_expr(self, re, &ctx)?;
                if v != Value::Null {
                    r_sample = Some(v);
                    break;
                }
            }
            if let (Some(lv), Some(rv)) = (l_sample, r_sample)
                && type_class(&lv) != type_class(&rv)
            {
                // Preserve exact error semantics from nested-loop comparison.
                compare(&lv, &rv)?;
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn eval_equi_key(
        &mut self,
        row_values: &[Value],
        fields: &Arc<Vec<Field>>,
        equi_keys: &[(SideExpr, SideExpr)],
        use_left: bool,
    ) -> Result<Option<Vec<u8>>> {
        let row = self.budget.row(row_values.to_vec())?;
        let ctx = Eval::new(fields.clone(), row);
        let mut kvals = Vec::with_capacity(equi_keys.len());
        for (le, re) in equi_keys {
            let expr = if use_left { le } else { re };
            let v = eval_side_expr(self, expr, &ctx)?;
            if v == Value::Null {
                return Ok(None);
            }
            kvals.push(v);
        }
        Ok(Some(key(&kvals)?))
    }

    #[allow(clippy::too_many_arguments)]
    fn grace_hash_join_rows(
        &mut self,
        left: &Relation,
        right: &Relation,
        kind: JoinKind,
        joined_fields: &Arc<Vec<Field>>,
        layout: &OutputLayout,
        equi_keys: &[(SideExpr, SideExpr)],
        residuals: &[ast::Expr],
        build_right: bool,
    ) -> Result<Vec<Row>> {
        let spill_opts = self.spill.clone().expect("grace join requires spill");
        let mut part =
            super::spill::GraceJoinPartitioner::new(spill_opts, self.budget.cancellation.clone())?;
        let mut out = Vec::new();
        let null_left = vec![Value::Null; left.fields.len()];
        let null_right = vec![Value::Null; right.fields.len()];

        for lrow in &left.rows {
            self.budget.step()?;
            if let Some(k) = self.eval_equi_key(&lrow.values, &left.fields, equi_keys, true)? {
                part.push_left(&k, &lrow.values)?;
            } else {
                match kind {
                    JoinKind::Left | JoinKind::Full => {
                        out.push(self.build_joined_row(layout, kind, &lrow.values, &null_right)?);
                    }
                    JoinKind::LeftAnti => out.push(lrow.clone()),
                    _ => {}
                }
            }
        }
        for rrow in &right.rows {
            self.budget.step()?;
            if let Some(k) = self.eval_equi_key(&rrow.values, &right.fields, equi_keys, false)? {
                part.push_right(&k, &rrow.values)?;
            } else {
                match kind {
                    JoinKind::Right | JoinKind::Full => {
                        out.push(self.build_joined_row(layout, kind, &null_left, &rrow.values)?);
                    }
                    JoinKind::RightAnti => out.push(rrow.clone()),
                    _ => {}
                }
            }
        }
        part.flush()?;

        for p in 0..part.num_partitions() {
            let (left_entries, right_entries) = part.drain_pair(p)?;
            if left_entries.is_empty() && right_entries.is_empty() {
                continue;
            }
            if build_right {
                let mut map: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
                for (ri, (k, _)) in right_entries.iter().enumerate() {
                    map.entry(k.clone()).or_default().push(ri);
                }
                let mut right_matched = if kind.right_outer() {
                    vec![false; right_entries.len()]
                } else {
                    Vec::new()
                };
                for (lk, lvals) in &left_entries {
                    self.budget.step()?;
                    let mut matched = false;
                    if let Some(candidates) = map.get(lk) {
                        for &ri in candidates {
                            self.budget.step()?;
                            let rvals = &right_entries[ri].1;
                            if !self.residuals_pass(residuals, joined_fields, lvals, rvals)? {
                                continue;
                            }
                            matched = true;
                            if kind.right_outer() {
                                right_matched[ri] = true;
                            }
                            match kind {
                                JoinKind::LeftSemi => {
                                    out.push(self.budget.row(lvals.clone())?);
                                    break;
                                }
                                JoinKind::LeftAnti => break,
                                _ => {
                                    out.push(self.build_joined_row(layout, kind, lvals, rvals)?);
                                }
                            }
                        }
                    }
                    if !matched {
                        match kind {
                            JoinKind::Left | JoinKind::Full => {
                                out.push(self.build_joined_row(
                                    layout,
                                    kind,
                                    lvals,
                                    &null_right,
                                )?);
                            }
                            JoinKind::LeftAnti => out.push(self.budget.row(lvals.clone())?),
                            _ => {}
                        }
                    }
                }
                if kind.right_outer() {
                    for (ri, (_, rvals)) in right_entries.iter().enumerate() {
                        if !right_matched[ri] {
                            out.push(self.build_joined_row(layout, kind, &null_left, rvals)?);
                        }
                    }
                }
            } else {
                let mut map: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
                for (li, (k, _)) in left_entries.iter().enumerate() {
                    map.entry(k.clone()).or_default().push(li);
                }
                let mut left_matched = if kind.left_outer() {
                    vec![false; left_entries.len()]
                } else {
                    Vec::new()
                };
                for (rk, rvals) in &right_entries {
                    self.budget.step()?;
                    let mut matched = false;
                    if let Some(candidates) = map.get(rk) {
                        for &li in candidates {
                            self.budget.step()?;
                            let lvals = &left_entries[li].1;
                            if !self.residuals_pass(residuals, joined_fields, lvals, rvals)? {
                                continue;
                            }
                            matched = true;
                            if kind.left_outer() {
                                left_matched[li] = true;
                            }
                            match kind {
                                JoinKind::RightSemi => {
                                    out.push(self.budget.row(rvals.clone())?);
                                    break;
                                }
                                JoinKind::RightAnti => break,
                                _ => {
                                    out.push(self.build_joined_row(layout, kind, lvals, rvals)?);
                                }
                            }
                        }
                    }
                    if !matched {
                        match kind {
                            JoinKind::Right | JoinKind::Full => {
                                out.push(self.build_joined_row(layout, kind, &null_left, rvals)?);
                            }
                            JoinKind::RightAnti => out.push(self.budget.row(rvals.clone())?),
                            _ => {}
                        }
                    }
                }
                if kind.left_outer() {
                    for (li, (_, lvals)) in left_entries.iter().enumerate() {
                        if !left_matched[li] {
                            out.push(self.build_joined_row(layout, kind, lvals, &null_right)?);
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn hash_join_rows(
        &mut self,
        left: &Relation,
        right: &Relation,
        kind: JoinKind,
        joined_fields: &Arc<Vec<Field>>,
        layout: &OutputLayout,
        equi_keys: &[(SideExpr, SideExpr)],
        residuals: &[ast::Expr],
    ) -> Result<Vec<Row>> {
        let build_right = match kind {
            JoinKind::Left | JoinKind::LeftSemi | JoinKind::LeftAnti => true,
            JoinKind::Right | JoinKind::RightSemi | JoinKind::RightAnti => false,
            JoinKind::Inner | JoinKind::Full => right.rows.len() <= left.rows.len(),
        };
        let build_len = if build_right {
            right.rows.len()
        } else {
            left.rows.len()
        };
        if self.spill.is_some()
            && build_len > 0
            && self
                .budget
                .exceeds_memory_budget(build_len.saturating_mul(64))
        {
            return self.grace_hash_join_rows(
                left,
                right,
                kind,
                joined_fields,
                layout,
                equi_keys,
                residuals,
                build_right,
            );
        }

        let mut map: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        let mut map_charges = Vec::new();

        if build_right {
            for (ri, rrow) in right.rows.iter().enumerate() {
                self.budget.step()?;
                let rctx = Eval::new(right.fields.clone(), rrow.clone());
                let mut kvals = Vec::with_capacity(equi_keys.len());
                let mut has_null = false;
                for (_, re) in equi_keys {
                    let v = eval_side_expr(self, re, &rctx)?;
                    if v == Value::Null {
                        has_null = true;
                        break;
                    }
                    kvals.push(v);
                }
                if !has_null {
                    let k = key(&kvals)?;
                    map_charges.push(self.budget.charge(k.len().saturating_add(48))?);
                    map.entry(k).or_default().push(ri);
                }
            }

            let mut right_matched = if kind.right_outer() {
                vec![false; right.rows.len()]
            } else {
                Vec::new()
            };
            let mut out = Vec::new();
            let null_right = vec![Value::Null; right.fields.len()];

            for lrow in &left.rows {
                self.budget.step()?;
                let lctx = Eval::new(left.fields.clone(), lrow.clone());
                let mut kvals = Vec::with_capacity(equi_keys.len());
                let mut has_null = false;
                for (le, _) in equi_keys {
                    let v = eval_side_expr(self, le, &lctx)?;
                    if v == Value::Null {
                        has_null = true;
                        break;
                    }
                    kvals.push(v);
                }
                let mut matched = false;
                if !has_null {
                    let k = key(&kvals)?;
                    if let Some(candidates) = map.get(&k) {
                        for &ri in candidates {
                            self.budget.step()?;
                            let rrow = &right.rows[ri];
                            if !self.residuals_pass(
                                residuals,
                                joined_fields,
                                &lrow.values,
                                &rrow.values,
                            )? {
                                continue;
                            }
                            matched = true;
                            if kind.right_outer() {
                                right_matched[ri] = true;
                            }
                            match kind {
                                JoinKind::LeftSemi => {
                                    out.push(lrow.clone());
                                    break;
                                }
                                JoinKind::LeftAnti => break,
                                _ => {
                                    out.push(self.build_joined_row(
                                        layout,
                                        kind,
                                        &lrow.values,
                                        &rrow.values,
                                    )?);
                                }
                            }
                        }
                    }
                }
                if !matched {
                    match kind {
                        JoinKind::Left | JoinKind::Full => {
                            out.push(self.build_joined_row(
                                layout,
                                kind,
                                &lrow.values,
                                &null_right,
                            )?);
                        }
                        JoinKind::LeftAnti => {
                            out.push(lrow.clone());
                        }
                        _ => {}
                    }
                }
            }

            if kind.right_outer() {
                let null_left = vec![Value::Null; left.fields.len()];
                for (ri, rrow) in right.rows.iter().enumerate() {
                    if !right_matched[ri] {
                        out.push(self.build_joined_row(layout, kind, &null_left, &rrow.values)?);
                    }
                }
            }
            Ok(out)
        } else {
            // Build on `left`, probe with `right`
            for (li, lrow) in left.rows.iter().enumerate() {
                self.budget.step()?;
                let lctx = Eval::new(left.fields.clone(), lrow.clone());
                let mut kvals = Vec::with_capacity(equi_keys.len());
                let mut has_null = false;
                for (le, _) in equi_keys {
                    let v = eval_side_expr(self, le, &lctx)?;
                    if v == Value::Null {
                        has_null = true;
                        break;
                    }
                    kvals.push(v);
                }
                if !has_null {
                    let k = key(&kvals)?;
                    map_charges.push(self.budget.charge(k.len().saturating_add(48))?);
                    map.entry(k).or_default().push(li);
                }
            }

            let mut left_matched = if kind.left_outer() {
                vec![false; left.rows.len()]
            } else {
                Vec::new()
            };
            let mut out = Vec::new();
            let null_left = vec![Value::Null; left.fields.len()];

            for rrow in &right.rows {
                self.budget.step()?;
                let rctx = Eval::new(right.fields.clone(), rrow.clone());
                let mut kvals = Vec::with_capacity(equi_keys.len());
                let mut has_null = false;
                for (_, re) in equi_keys {
                    let v = eval_side_expr(self, re, &rctx)?;
                    if v == Value::Null {
                        has_null = true;
                        break;
                    }
                    kvals.push(v);
                }
                let mut matched = false;
                if !has_null {
                    let k = key(&kvals)?;
                    if let Some(candidates) = map.get(&k) {
                        for &li in candidates {
                            self.budget.step()?;
                            let lrow = &left.rows[li];
                            if !self.residuals_pass(
                                residuals,
                                joined_fields,
                                &lrow.values,
                                &rrow.values,
                            )? {
                                continue;
                            }
                            matched = true;
                            if kind.left_outer() {
                                left_matched[li] = true;
                            }
                            match kind {
                                JoinKind::RightSemi => {
                                    out.push(rrow.clone());
                                    break;
                                }
                                JoinKind::RightAnti => break,
                                _ => {
                                    out.push(self.build_joined_row(
                                        layout,
                                        kind,
                                        &lrow.values,
                                        &rrow.values,
                                    )?);
                                }
                            }
                        }
                    }
                }
                if !matched {
                    match kind {
                        JoinKind::Right | JoinKind::Full => {
                            out.push(self.build_joined_row(
                                layout,
                                kind,
                                &null_left,
                                &rrow.values,
                            )?);
                        }
                        JoinKind::RightAnti => {
                            out.push(rrow.clone());
                        }
                        _ => {}
                    }
                }
            }

            if kind.left_outer() {
                let null_right = vec![Value::Null; right.fields.len()];
                for (li, lrow) in left.rows.iter().enumerate() {
                    if !left_matched[li] {
                        out.push(self.build_joined_row(layout, kind, &lrow.values, &null_right)?);
                    }
                }
            }
            Ok(out)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn nested_loop_join_rows(
        &mut self,
        left: &Relation,
        right: &Relation,
        kind: JoinKind,
        joined_fields: &Arc<Vec<Field>>,
        layout: &OutputLayout,
        on_expr: Option<&ast::Expr>,
        using_pairs: Option<&[(usize, usize)]>,
    ) -> Result<Vec<Row>> {
        let mut right_matched = vec![false; right.rows.len()];
        let mut left_matched = vec![false; left.rows.len()];
        let mut out = Vec::new();

        for (li, lrow) in left.rows.iter().enumerate() {
            for (ri, rrow) in right.rows.iter().enumerate() {
                self.budget.step()?;
                let passed = if let Some(pairs) = using_pairs {
                    using_pair_matches(&lrow.values, &rrow.values, pairs)?
                } else if let Some(e) = on_expr {
                    let mut values = lrow.values.clone();
                    values.extend(rrow.values.iter().cloned());
                    let combined = self.budget.row(values)?;
                    let eval = Eval::new(joined_fields.clone(), combined);
                    truth(&self.eval(e, &eval)?)? == Some(true)
                } else {
                    true
                };
                if passed {
                    left_matched[li] = true;
                    right_matched[ri] = true;
                    if !matches!(
                        kind,
                        JoinKind::LeftAnti | JoinKind::RightAnti | JoinKind::RightSemi
                    ) {
                        if kind == JoinKind::LeftSemi {
                            out.push(lrow.clone());
                            break;
                        }
                        out.push(self.build_joined_row(
                            layout,
                            kind,
                            &lrow.values,
                            &rrow.values,
                        )?);
                    }
                }
            }
            if !left_matched[li] {
                if kind.left_outer() {
                    let null_right = vec![Value::Null; right.fields.len()];
                    out.push(self.build_joined_row(layout, kind, &lrow.values, &null_right)?);
                } else if kind == JoinKind::LeftAnti {
                    out.push(lrow.clone());
                }
            }
        }

        if matches!(kind, JoinKind::RightSemi | JoinKind::RightAnti) || kind.right_outer() {
            let null_left = vec![Value::Null; left.fields.len()];
            for (ri, rrow) in right.rows.iter().enumerate() {
                match kind {
                    JoinKind::RightSemi if right_matched[ri] => out.push(rrow.clone()),
                    JoinKind::RightAnti if !right_matched[ri] => out.push(rrow.clone()),
                    JoinKind::Right | JoinKind::Full if !right_matched[ri] => {
                        out.push(self.build_joined_row(layout, kind, &null_left, &rrow.values)?);
                    }
                    _ => {}
                }
            }
        }
        Ok(out)
    }

    fn residuals_pass(
        &mut self,
        residuals: &[ast::Expr],
        joined_fields: &Arc<Vec<Field>>,
        left_vals: &[Value],
        right_vals: &[Value],
    ) -> Result<bool> {
        if residuals.is_empty() {
            return Ok(true);
        }
        let mut combined = Vec::with_capacity(left_vals.len() + right_vals.len());
        combined.extend(left_vals.iter().cloned());
        combined.extend(right_vals.iter().cloned());
        let row = self.budget.row(combined)?;
        let eval = Eval::new(joined_fields.clone(), row);
        for e in residuals {
            if truth(&self.eval(e, &eval)?)? != Some(true) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn build_joined_row(
        &self,
        layout: &OutputLayout,
        kind: JoinKind,
        left_vals: &[Value],
        right_vals: &[Value],
    ) -> Result<Row> {
        if let Some(u) = &layout.using {
            let mut out = Vec::with_capacity(u.pairs.len() + u.rem_left.len() + u.rem_right.len());
            for &(li, ri) in &u.pairs {
                let v = if left_vals[li] != Value::Null {
                    left_vals[li].clone()
                } else {
                    right_vals[ri].clone()
                };
                out.push(v);
            }
            for &li in &u.rem_left {
                out.push(left_vals[li].clone());
            }
            for &ri in &u.rem_right {
                out.push(right_vals[ri].clone());
            }
            return self.budget.row(out);
        }
        match kind {
            JoinKind::LeftSemi | JoinKind::LeftAnti => self.budget.row(left_vals.to_vec()),
            JoinKind::RightSemi | JoinKind::RightAnti => self.budget.row(right_vals.to_vec()),
            _ => {
                let mut out = Vec::with_capacity(left_vals.len() + right_vals.len());
                out.extend(left_vals.iter().cloned());
                out.extend(right_vals.iter().cloned());
                let _ = value_bytes(&out);
                self.budget.row(out)
            }
        }
    }
}

fn eval_side_expr(engine: &mut Engine<'_>, se: &SideExpr, ctx: &Eval) -> Result<Value> {
    match se {
        SideExpr::Column(i) => Ok(ctx.row.values[*i].clone()),
        SideExpr::Ast(e) => engine.eval(e, ctx),
    }
}

fn using_pair_matches(
    left_vals: &[Value],
    right_vals: &[Value],
    pairs: &[(usize, usize)],
) -> Result<bool> {
    for &(li, ri) in pairs {
        let (lv, rv) = (&left_vals[li], &right_vals[ri]);
        if *lv == Value::Null || *rv == Value::Null {
            return Ok(false);
        }
        if !compare(lv, rv)?.is_eq() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn is_lateral_factor(f: &ast::TableFactor) -> bool {
    match f {
        ast::TableFactor::Function { .. } | ast::TableFactor::UNNEST { .. } => true,
        ast::TableFactor::Table { args, .. } => args.is_some(),
        ast::TableFactor::Derived { lateral, .. } => *lateral,
        _ => false,
    }
}

fn unique_field_index(fields: &[Field], name: &str) -> Result<usize> {
    let mut found = None;
    for (i, f) in fields.iter().enumerate() {
        if f.name == name {
            if found.is_some() {
                return Err(Error::Invalid("ambiguous column in JOIN USING".into()));
            }
            found = Some(i);
        }
    }
    found.ok_or_else(|| Error::Invalid(format!("unknown SQL column {name} in JOIN USING")))
}

fn resolve_using_pairs(
    left: &[Field],
    right: &[Field],
    names: &[String],
) -> Result<Vec<(usize, usize)>> {
    let mut pairs = Vec::with_capacity(names.len());
    let mut seen = HashSet::new();
    for n in names {
        if !seen.insert(n.clone()) {
            return Err(Error::Invalid("duplicate column in JOIN USING".into()));
        }
        let li = unique_field_index(left, n)?;
        let ri = unique_field_index(right, n)?;
        pairs.push((li, ri));
    }
    Ok(pairs)
}

fn natural_common_names(left: &[Field], right: &[Field]) -> Result<Vec<String>> {
    let mut names = Vec::new();
    let mut seen = HashSet::new();
    for lf in left {
        if right.iter().any(|rf| rf.name == lf.name) && seen.insert(lf.name.clone()) {
            names.push(lf.name.clone());
        }
    }
    Ok(names)
}

fn build_output_layout(
    left: &[Field],
    right: &[Field],
    kind: JoinKind,
    using_pairs: Option<&[(usize, usize)]>,
) -> OutputLayout {
    if !kind.is_semi_or_anti()
        && let Some(pairs) = using_pairs
    {
        let left_used: HashSet<usize> = pairs.iter().map(|p| p.0).collect();
        let right_used: HashSet<usize> = pairs.iter().map(|p| p.1).collect();
        let rem_left: Vec<usize> = (0..left.len()).filter(|i| !left_used.contains(i)).collect();
        let rem_right: Vec<usize> = (0..right.len())
            .filter(|i| !right_used.contains(i))
            .collect();
        let mut fields = Vec::with_capacity(pairs.len() + rem_left.len() + rem_right.len());
        for &(li, ri) in pairs {
            let mut f = left[li].clone();
            f.qualifier = None;
            f.nullable = match kind {
                JoinKind::Inner => left[li].nullable && right[ri].nullable,
                JoinKind::Left => left[li].nullable,
                JoinKind::Right => right[ri].nullable,
                JoinKind::Full => true,
                _ => f.nullable,
            };
            fields.push(f);
        }
        for &li in &rem_left {
            let mut f = left[li].clone();
            f.nullable |= kind.right_outer();
            fields.push(f);
        }
        for &ri in &rem_right {
            let mut f = right[ri].clone();
            f.nullable |= kind.left_outer();
            fields.push(f);
        }
        return OutputLayout {
            fields: Arc::new(fields),
            using: Some(UsingLayout {
                pairs: pairs.to_vec(),
                rem_left,
                rem_right,
            }),
        };
    }

    let fields = match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti => Arc::new(left.to_vec()),
        JoinKind::RightSemi | JoinKind::RightAnti => Arc::new(right.to_vec()),
        _ => {
            let mut f = left.to_vec();
            for c in &mut f {
                c.nullable |= kind.right_outer();
            }
            f.extend(right.iter().cloned().map(|mut c| {
                c.nullable |= kind.left_outer();
                c
            }));
            Arc::new(f)
        }
    };
    OutputLayout {
        fields,
        using: None,
    }
}

fn split_conjuncts<'a>(e: &'a ast::Expr, out: &mut Vec<&'a ast::Expr>) {
    match e {
        ast::Expr::Nested(inner) => split_conjuncts(inner, out),
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            split_conjuncts(left, out);
            split_conjuncts(right, out);
        }
        _ => out.push(e),
    }
}

fn extract_equi_pair(
    e: &ast::Expr,
    left: &[Field],
    right: &[Field],
) -> Option<(ast::Expr, ast::Expr)> {
    let inner = match e {
        ast::Expr::Nested(n) => n,
        other => other,
    };
    let ast::Expr::BinaryOp {
        left: lhs,
        op: ast::BinaryOperator::Eq,
        right: rhs,
    } = inner
    else {
        return None;
    };
    let ls = expr_side(lhs, left, right);
    let rs = expr_side(rhs, left, right);
    match (ls, rs) {
        (Side::Left, Side::Right) => Some((*lhs.clone(), *rhs.clone())),
        (Side::Right, Side::Left) => Some((*rhs.clone(), *lhs.clone())),
        _ => None,
    }
}

fn merge_side(a: Side, b: Side) -> Side {
    match (a, b) {
        (Side::Const, x) | (x, Side::Const) => x,
        (Side::Left, Side::Left) => Side::Left,
        (Side::Right, Side::Right) => Side::Right,
        _ => Side::Both,
    }
}

fn name_side(names: &[String], left: &[Field], right: &[Field]) -> Side {
    let matches_side = |fields: &[Field]| -> bool {
        let mut count = 0usize;
        for f in fields {
            let hit = match names {
                [n] => f.name == *n,
                [q, n] => f.name == *n && f.qualifier.as_ref() == Some(q),
                _ => false,
            };
            if hit {
                count += 1;
            }
        }
        count == 1
    };
    match (matches_side(left), matches_side(right)) {
        (true, false) => Side::Left,
        (false, true) => Side::Right,
        (false, false) => Side::Const,
        (true, true) => Side::Both,
    }
}

fn expr_side(e: &ast::Expr, left: &[Field], right: &[Field]) -> Side {
    use ast::Expr as E;
    match e {
        E::Identifier(i) => name_side(&[ident(i)], left, right),
        E::CompoundIdentifier(ids) => {
            let names: Vec<String> = ids.iter().map(ident).collect();
            name_side(&names, left, right)
        }
        E::Value(_) => Side::Const,
        E::Nested(inner)
        | E::UnaryOp { expr: inner, .. }
        | E::Cast { expr: inner, .. }
        | E::IsNull(inner)
        | E::IsNotNull(inner) => expr_side(inner, left, right),
        E::BinaryOp {
            left: l, right: r, ..
        } => merge_side(expr_side(l, left, right), expr_side(r, left, right)),
        E::Between {
            expr, low, high, ..
        } => merge_side(
            expr_side(expr, left, right),
            merge_side(expr_side(low, left, right), expr_side(high, left, right)),
        ),
        E::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let mut s = operand
                .as_ref()
                .map_or(Side::Const, |o| expr_side(o, left, right));
            for c in conditions {
                s = merge_side(s, expr_side(&c.condition, left, right));
                s = merge_side(s, expr_side(&c.result, left, right));
            }
            if let Some(el) = else_result {
                s = merge_side(s, expr_side(el, left, right));
            }
            s
        }
        E::Function(f) => {
            if let ast::FunctionArguments::List(list) = &f.args {
                let mut s = Side::Const;
                for arg in &list.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ae)) = arg {
                        s = merge_side(s, expr_side(ae, left, right));
                    } else {
                        return Side::Both;
                    }
                }
                s
            } else {
                Side::Both
            }
        }
        _ => Side::Both,
    }
}
