//! Bounded Thompson / PikeVM NFA regular expression engine (linear-time, ReDoS-proof).
use super::Budget;
use crate::{Error, Result};

const MAX_PATTERN_LEN: usize = 4096;
const MAX_STATES: usize = 1024;
const MAX_GROUPS: usize = 16;

#[derive(Clone, Debug)]
enum ClassAtom {
    Range(char, char),
    Digit,
    NonDigit,
    Word,
    NonWord,
    Space,
    NonSpace,
}

#[derive(Clone, Debug)]
struct CharClass {
    negated: bool,
    atoms: Vec<ClassAtom>,
}

impl CharClass {
    fn matches(&self, ch: char) -> bool {
        let hit = self.atoms.iter().any(|a| match a {
            ClassAtom::Range(lo, hi) => *lo <= ch && ch <= *hi,
            ClassAtom::Digit => ch.is_ascii_digit(),
            ClassAtom::NonDigit => !ch.is_ascii_digit(),
            ClassAtom::Word => ch.is_ascii_alphanumeric() || ch == '_',
            ClassAtom::NonWord => !(ch.is_ascii_alphanumeric() || ch == '_'),
            ClassAtom::Space => ch.is_whitespace(),
            ClassAtom::NonSpace => !ch.is_whitespace(),
        });
        hit != self.negated
    }
}

#[derive(Clone, Debug)]
enum Ast {
    Empty,
    Literal(char),
    Any,
    Digit(bool),
    Word(bool),
    Space(bool),
    Class(CharClass),
    AnchorStart,
    AnchorEnd,
    Group(usize, Box<Ast>),
    Concat(Vec<Ast>),
    Alt(Vec<Ast>),
    Repeat {
        node: Box<Ast>,
        min: usize,
        max: Option<usize>,
        greedy: bool,
    },
}

struct Parser<'a> {
    chars: Vec<char>,
    pos: usize,
    next_group: usize,
    case_insensitive: bool,
    _marker: std::marker::PhantomData<&'a str>,
}

impl<'a> Parser<'a> {
    fn new(pattern: &'a str, case_insensitive: bool) -> Result<Self> {
        if pattern.len() > MAX_PATTERN_LEN {
            return Err(Error::Invalid(
                "regex pattern exceeds maximum length".into(),
            ));
        }
        Ok(Self {
            chars: pattern.chars().collect(),
            pos: 0,
            next_group: 1,
            case_insensitive,
            _marker: std::marker::PhantomData,
        })
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn parse_alt(&mut self) -> Result<Ast> {
        let mut branches = vec![self.parse_concat()?];
        while self.peek() == Some('|') {
            self.pos += 1;
            branches.push(self.parse_concat()?);
        }
        if branches.len() == 1 {
            Ok(branches.pop().expect("branch"))
        } else {
            Ok(Ast::Alt(branches))
        }
    }

    fn parse_concat(&mut self) -> Result<Ast> {
        let mut items = Vec::new();
        while let Some(c) = self.peek() {
            if c == ')' || c == '|' {
                break;
            }
            if let Some(item) = self.parse_quantified()? {
                items.push(item);
            }
        }
        match items.len() {
            0 => Ok(Ast::Empty),
            1 => Ok(items.pop().expect("item")),
            _ => Ok(Ast::Concat(items)),
        }
    }

    fn parse_quantified(&mut self) -> Result<Option<Ast>> {
        let Some(atom) = self.parse_atom()? else {
            return Ok(None);
        };
        let mut node = atom;
        loop {
            let (min, max) = match self.peek() {
                Some('*') => {
                    self.pos += 1;
                    (0, None)
                }
                Some('+') => {
                    self.pos += 1;
                    (1, None)
                }
                Some('?') => {
                    self.pos += 1;
                    (0, Some(1))
                }
                Some('{') => {
                    if let Some((mn, mx)) = self.try_parse_brace() {
                        (mn, mx)
                    } else {
                        break;
                    }
                }
                _ => break,
            };
            let greedy = if self.peek() == Some('?') {
                self.pos += 1;
                false
            } else {
                true
            };
            node = Ast::Repeat {
                node: Box::new(node),
                min,
                max,
                greedy,
            };
        }
        Ok(Some(node))
    }

    fn try_parse_brace(&mut self) -> Option<(usize, Option<usize>)> {
        let save = self.pos;
        self.pos += 1; // '{'
        let min = self.read_uint()?;
        let max = match self.peek() {
            Some('}') => {
                self.pos += 1;
                Some(min)
            }
            Some(',') => {
                self.pos += 1;
                if self.peek() == Some('}') {
                    self.pos += 1;
                    None
                } else if let Some(mx) = self.read_uint()
                    && self.peek() == Some('}')
                {
                    self.pos += 1;
                    Some(mx)
                } else {
                    self.pos = save;
                    return None;
                }
            }
            _ => {
                self.pos = save;
                return None;
            }
        };
        if let Some(mx) = max
            && mx < min
        {
            self.pos = save;
            return None;
        }
        if min > 256 || max.is_some_and(|mx| mx > 256) {
            self.pos = save;
            return None;
        }
        Some((min, max))
    }

    fn read_uint(&mut self) -> Option<usize> {
        let start = self.pos;
        let mut val = 0usize;
        while let Some(c) = self.peek()
            && c.is_ascii_digit()
        {
            self.pos += 1;
            val = val
                .saturating_mul(10)
                .saturating_add((c as usize) - ('0' as usize));
        }
        if self.pos == start { None } else { Some(val) }
    }

    fn parse_atom(&mut self) -> Result<Option<Ast>> {
        let Some(c) = self.peek() else {
            return Ok(None);
        };
        match c {
            '.' => {
                self.pos += 1;
                Ok(Some(Ast::Any))
            }
            '^' => {
                self.pos += 1;
                Ok(Some(Ast::AnchorStart))
            }
            '$' => {
                self.pos += 1;
                Ok(Some(Ast::AnchorEnd))
            }
            '*' | '+' | '?' => Err(Error::Invalid("unexpected regex quantifier".into())),
            '(' => {
                self.pos += 1;
                if self.peek() == Some('?') {
                    self.pos += 1;
                    match self.peek() {
                        Some(':') => {
                            self.pos += 1;
                            let inner = self.parse_alt()?;
                            if self.peek() != Some(')') {
                                return Err(Error::Invalid("unclosed regex group".into()));
                            }
                            self.pos += 1;
                            Ok(Some(inner))
                        }
                        Some('i') => {
                            self.pos += 1;
                            if self.peek() == Some(')') {
                                self.pos += 1;
                                self.case_insensitive = true;
                                return Ok(None);
                            }
                            if self.peek() == Some(':') {
                                self.pos += 1;
                                let old = self.case_insensitive;
                                self.case_insensitive = true;
                                let inner = self.parse_alt()?;
                                self.case_insensitive = old;
                                if self.peek() != Some(')') {
                                    return Err(Error::Invalid("unclosed regex group".into()));
                                }
                                self.pos += 1;
                                return Ok(Some(inner));
                            }
                            Err(Error::Invalid("unsupported regex inline flag".into()))
                        }
                        _ => Err(Error::Invalid("unsupported regex group syntax".into())),
                    }
                } else {
                    let g = self.next_group;
                    self.next_group += 1;
                    let inner = self.parse_alt()?;
                    if self.peek() != Some(')') {
                        return Err(Error::Invalid("unclosed regex group".into()));
                    }
                    self.pos += 1;
                    if g < MAX_GROUPS {
                        Ok(Some(Ast::Group(g, Box::new(inner))))
                    } else {
                        Ok(Some(inner))
                    }
                }
            }
            '[' => self.parse_class().map(Some),
            '\\' => {
                self.pos += 1;
                let Some(esc) = self.peek() else {
                    return Err(Error::Invalid("trailing backslash in regex".into()));
                };
                self.pos += 1;
                Ok(Some(match esc {
                    'd' => Ast::Digit(false),
                    'D' => Ast::Digit(true),
                    'w' => Ast::Word(false),
                    'W' => Ast::Word(true),
                    's' => Ast::Space(false),
                    'S' => Ast::Space(true),
                    'n' => Ast::Literal('\n'),
                    'r' => Ast::Literal('\r'),
                    't' => Ast::Literal('\t'),
                    other => Ast::Literal(other),
                }))
            }
            other => {
                self.pos += 1;
                Ok(Some(Ast::Literal(other)))
            }
        }
    }

    fn parse_class(&mut self) -> Result<Ast> {
        self.pos += 1; // '['
        let negated = if self.peek() == Some('^') {
            self.pos += 1;
            true
        } else {
            false
        };
        let mut atoms = Vec::new();
        let mut first = true;
        while let Some(c) = self.peek() {
            if c == ']' && !first {
                self.pos += 1;
                return Ok(Ast::Class(CharClass { negated, atoms }));
            }
            first = false;
            if c == '\\' {
                self.pos += 1;
                let Some(esc) = self.peek() else {
                    return Err(Error::Invalid("trailing backslash in regex class".into()));
                };
                self.pos += 1;
                match esc {
                    'd' => atoms.push(ClassAtom::Digit),
                    'D' => atoms.push(ClassAtom::NonDigit),
                    'w' => atoms.push(ClassAtom::Word),
                    'W' => atoms.push(ClassAtom::NonWord),
                    's' => atoms.push(ClassAtom::Space),
                    'S' => atoms.push(ClassAtom::NonSpace),
                    'n' => atoms.push(ClassAtom::Range('\n', '\n')),
                    'r' => atoms.push(ClassAtom::Range('\r', '\r')),
                    't' => atoms.push(ClassAtom::Range('\t', '\t')),
                    other => atoms.push(ClassAtom::Range(other, other)),
                }
                continue;
            }
            self.pos += 1;
            if self.peek() == Some('-') && self.chars.get(self.pos + 1).is_some_and(|&nc| nc != ']')
            {
                self.pos += 1; // '-'
                let end = self
                    .peek()
                    .ok_or_else(|| Error::Invalid("unclosed regex class".into()))?;
                self.pos += 1;
                if end < c {
                    return Err(Error::Invalid("invalid regex character range".into()));
                }
                atoms.push(ClassAtom::Range(c, end));
            } else {
                atoms.push(ClassAtom::Range(c, c));
            }
        }
        Err(Error::Invalid("unclosed regex character class".into()))
    }
}

#[derive(Clone)]
enum Inst {
    Match,
    Jump(usize),
    Split(usize, usize),
    Save(usize),
    AnchorStart,
    AnchorEnd,
    Pred(CharPred),
}

#[derive(Clone)]
enum CharPred {
    Any,
    Literal(char, bool),
    Digit(bool),
    Word(bool),
    Space(bool),
    Class(CharClass, bool),
}

impl CharPred {
    fn matches(&self, ch: char) -> bool {
        match self {
            Self::Any => ch != '\n',
            Self::Literal(c, ci) => {
                if *ci {
                    ch.eq_ignore_ascii_case(c) || ch.to_lowercase().eq(c.to_lowercase())
                } else {
                    ch == *c
                }
            }
            Self::Digit(neg) => ch.is_ascii_digit() != *neg,
            Self::Word(neg) => (ch.is_ascii_alphanumeric() || ch == '_') != *neg,
            Self::Space(neg) => ch.is_whitespace() != *neg,
            Self::Class(cls, ci) => {
                if *ci {
                    cls.matches(ch)
                        || ch.to_lowercase().any(|lc| cls.matches(lc))
                        || ch.to_uppercase().any(|uc| cls.matches(uc))
                } else {
                    cls.matches(ch)
                }
            }
        }
    }
}

struct Program {
    insts: Vec<Inst>,
    num_groups: usize,
}

impl Program {
    fn compile(pattern: &str, ci: bool) -> Result<Self> {
        let mut parser = Parser::new(pattern, ci)?;
        let ast = parser.parse_alt()?;
        if parser.pos != parser.chars.len() {
            return Err(Error::Invalid("unexpected trailing regex syntax".into()));
        }
        let mut insts = Vec::new();
        let ci = parser.case_insensitive;
        compile_node(&ast, &mut insts, ci)?;
        push_inst(&mut insts, Inst::Match)?;
        Ok(Self {
            insts,
            num_groups: parser.next_group.min(MAX_GROUPS),
        })
    }
}

fn push_inst(insts: &mut Vec<Inst>, inst: Inst) -> Result<usize> {
    if insts.len() >= MAX_STATES {
        return Err(Error::Invalid("regex NFA state limit exceeded".into()));
    }
    let idx = insts.len();
    insts.push(inst);
    Ok(idx)
}

fn compile_node(ast: &Ast, insts: &mut Vec<Inst>, ci: bool) -> Result<()> {
    match ast {
        Ast::Empty => {}
        Ast::Literal(c) => {
            push_inst(insts, Inst::Pred(CharPred::Literal(*c, ci)))?;
        }
        Ast::Any => {
            push_inst(insts, Inst::Pred(CharPred::Any))?;
        }
        Ast::Digit(neg) => {
            push_inst(insts, Inst::Pred(CharPred::Digit(*neg)))?;
        }
        Ast::Word(neg) => {
            push_inst(insts, Inst::Pred(CharPred::Word(*neg)))?;
        }
        Ast::Space(neg) => {
            push_inst(insts, Inst::Pred(CharPred::Space(*neg)))?;
        }
        Ast::Class(cls) => {
            push_inst(insts, Inst::Pred(CharPred::Class(cls.clone(), ci)))?;
        }
        Ast::AnchorStart => {
            push_inst(insts, Inst::AnchorStart)?;
        }
        Ast::AnchorEnd => {
            push_inst(insts, Inst::AnchorEnd)?;
        }
        Ast::Group(g, inner) => {
            push_inst(insts, Inst::Save(g * 2))?;
            compile_node(inner, insts, ci)?;
            push_inst(insts, Inst::Save(g * 2 + 1))?;
        }
        Ast::Concat(items) => {
            for item in items {
                compile_node(item, insts, ci)?;
            }
        }
        Ast::Alt(branches) => {
            let mut jump_ends = Vec::with_capacity(branches.len());
            for (idx, br) in branches.iter().enumerate() {
                if idx + 1 < branches.len() {
                    let split = push_inst(insts, Inst::Split(0, 0))?;
                    let left = insts.len();
                    compile_node(br, insts, ci)?;
                    let jmp = push_inst(insts, Inst::Jump(0))?;
                    jump_ends.push(jmp);
                    let right = insts.len();
                    insts[split] = Inst::Split(left, right);
                } else {
                    compile_node(br, insts, ci)?;
                }
            }
            let end = insts.len();
            for jmp in jump_ends {
                insts[jmp] = Inst::Jump(end);
            }
        }
        Ast::Repeat {
            node,
            min,
            max,
            greedy,
        } => {
            for _ in 0..*min {
                compile_node(node, insts, ci)?;
            }
            match max {
                None => {
                    let split = push_inst(insts, Inst::Split(0, 0))?;
                    let body = insts.len();
                    compile_node(node, insts, ci)?;
                    push_inst(insts, Inst::Jump(split))?;
                    let out = insts.len();
                    insts[split] = if *greedy {
                        Inst::Split(body, out)
                    } else {
                        Inst::Split(out, body)
                    };
                }
                Some(mx) => {
                    for _ in *min..*mx {
                        let split = push_inst(insts, Inst::Split(0, 0))?;
                        let body = insts.len();
                        compile_node(node, insts, ci)?;
                        let out = insts.len();
                        insts[split] = if *greedy {
                            Inst::Split(body, out)
                        } else {
                            Inst::Split(out, body)
                        };
                    }
                }
            }
        }
    }
    Ok(())
}

#[derive(Clone)]
struct Thread {
    pc: usize,
    caps: [Option<usize>; MAX_GROUPS * 2],
}

struct AddThreadCtx<'a> {
    prog: &'a Program,
    char_idx: usize,
    char_len: usize,
    list: &'a mut Vec<Thread>,
    visited: &'a mut [usize],
    gen_id: usize,
}

fn add_thread(ctx: &mut AddThreadCtx<'_>, pc: usize, caps: [Option<usize>; MAX_GROUPS * 2]) {
    if ctx.visited[pc] == ctx.gen_id {
        return;
    }
    ctx.visited[pc] = ctx.gen_id;
    match &ctx.prog.insts[pc] {
        Inst::Jump(target) => {
            add_thread(ctx, *target, caps);
        }
        Inst::Split(a, b) => {
            add_thread(ctx, *a, caps);
            add_thread(ctx, *b, caps);
        }
        Inst::Save(slot) => {
            let mut next_caps = caps;
            next_caps[*slot] = Some(ctx.char_idx);
            add_thread(ctx, pc + 1, next_caps);
        }
        Inst::AnchorStart => {
            if ctx.char_idx == 0 {
                add_thread(ctx, pc + 1, caps);
            }
        }
        Inst::AnchorEnd => {
            if ctx.char_idx == ctx.char_len {
                add_thread(ctx, pc + 1, caps);
            }
        }
        Inst::Pred(_) | Inst::Match => {
            ctx.list.push(Thread { pc, caps });
        }
    }
}

fn find_from(
    prog: &Program,
    chars: &[char],
    byte_offsets: &[usize],
    start_pos: usize,
    anchored_full: bool,
    budget: &Budget,
) -> Result<Option<[Option<usize>; MAX_GROUPS * 2]>> {
    let n = chars.len();
    let mut visited = vec![0usize; prog.insts.len()];
    let mut gen_id = 0usize;

    let search_end = if anchored_full { start_pos + 1 } else { n + 1 };
    for try_start in start_pos..search_end {
        budget.step()?;
        let mut curr: Vec<Thread> = Vec::new();
        let mut next: Vec<Thread> = Vec::new();
        let mut best: Option<[Option<usize>; MAX_GROUPS * 2]> = None;

        gen_id += 1;
        let mut init_caps = [None; MAX_GROUPS * 2];
        init_caps[0] = Some(try_start);
        {
            let mut ctx = AddThreadCtx {
                prog,
                char_idx: try_start,
                char_len: n,
                list: &mut curr,
                visited: &mut visited,
                gen_id,
            };
            add_thread(&mut ctx, 0, init_caps);
        }

        let mut pos = try_start;
        loop {
            if curr.is_empty() {
                break;
            }
            let mut active_limit = curr.len();
            for (idx, t) in curr.iter().enumerate() {
                if matches!(prog.insts[t.pc], Inst::Match) {
                    if !anchored_full || pos == n {
                        let mut m = t.caps;
                        m[1] = Some(pos);
                        best = Some(m);
                        active_limit = idx;
                    }
                    break;
                }
            }
            if pos >= n {
                break;
            }
            budget.step()?;
            let ch = chars[pos];
            gen_id += 1;
            next.clear();
            {
                let mut ctx = AddThreadCtx {
                    prog,
                    char_idx: pos + 1,
                    char_len: n,
                    list: &mut next,
                    visited: &mut visited,
                    gen_id,
                };
                for t in &curr[..active_limit] {
                    if let Inst::Pred(pred) = &prog.insts[t.pc]
                        && pred.matches(ch)
                    {
                        add_thread(&mut ctx, t.pc + 1, t.caps);
                    }
                }
            }
            std::mem::swap(&mut curr, &mut next);
            pos += 1;
        }
        if let Some(m) = best {
            let _ = byte_offsets;
            return Ok(Some(m));
        }
    }
    Ok(None)
}

fn index_chars(s: &str) -> (Vec<char>, Vec<usize>) {
    let mut chars = Vec::new();
    let mut offsets = Vec::new();
    for (b, c) in s.char_indices() {
        chars.push(c);
        offsets.push(b);
    }
    offsets.push(s.len());
    (chars, offsets)
}

fn parse_flags(flags: &str) -> Result<(bool, bool)> {
    let mut ci = false;
    let mut global = false;
    for ch in flags.chars() {
        match ch {
            'i' => ci = true,
            'g' => global = true,
            'c' => ci = false,
            _ => return Err(Error::Invalid(format!("unsupported regex flag '{ch}'"))),
        }
    }
    Ok((ci, global))
}

pub(super) fn is_match(
    haystack: &str,
    pattern: &str,
    flags: &str,
    budget: &Budget,
) -> Result<bool> {
    let (ci, _) = parse_flags(flags)?;
    let prog = Program::compile(pattern, ci)?;
    let (chars, offsets) = index_chars(haystack);
    Ok(find_from(&prog, &chars, &offsets, 0, false, budget)?.is_some())
}

pub(super) fn full_match(
    haystack: &str,
    pattern: &str,
    flags: &str,
    budget: &Budget,
) -> Result<bool> {
    let (ci, _) = parse_flags(flags)?;
    let prog = Program::compile(pattern, ci)?;
    let (chars, offsets) = index_chars(haystack);
    Ok(find_from(&prog, &chars, &offsets, 0, true, budget)?.is_some())
}

pub(super) fn extract(
    haystack: &str,
    pattern: &str,
    group: usize,
    flags: &str,
    budget: &Budget,
) -> Result<Option<String>> {
    let (ci, _) = parse_flags(flags)?;
    let prog = Program::compile(pattern, ci)?;
    if group >= prog.num_groups {
        return Ok(None);
    }
    let (chars, offsets) = index_chars(haystack);
    let Some(caps) = find_from(&prog, &chars, &offsets, 0, false, budget)? else {
        return Ok(None);
    };
    let (Some(s), Some(e)) = (caps[group * 2], caps[group * 2 + 1]) else {
        return Ok(None);
    };
    Ok(Some(haystack[offsets[s]..offsets[e]].to_string()))
}

pub(super) fn replace(
    haystack: &str,
    pattern: &str,
    replacement: &str,
    flags: &str,
    budget: &Budget,
) -> Result<String> {
    let (ci, global) = parse_flags(flags)?;
    let prog = Program::compile(pattern, ci)?;
    let (chars, offsets) = index_chars(haystack);
    let mut out = String::new();
    let mut cur = 0usize;
    let n = chars.len();
    loop {
        if cur > n {
            break;
        }
        let Some(caps) = find_from(&prog, &chars, &offsets, cur, false, budget)? else {
            out.push_str(&haystack[offsets[cur]..]);
            break;
        };
        let ms = caps[0].expect("match start");
        let me = caps[1].expect("match end");
        out.push_str(&haystack[offsets[cur]..offsets[ms]]);
        expand_replacement(&mut out, replacement, haystack, &offsets, &caps);
        if !global {
            out.push_str(&haystack[offsets[me]..]);
            break;
        }
        if me == ms {
            if me >= n {
                break;
            }
            out.push(chars[me]);
            cur = me + 1;
        } else {
            cur = me;
        }
    }
    Ok(out)
}

fn expand_replacement(
    out: &mut String,
    repl: &str,
    haystack: &str,
    offsets: &[usize],
    caps: &[Option<usize>; MAX_GROUPS * 2],
) {
    let bytes: Vec<char> = repl.chars().collect();
    let mut i = 0;
    while i < bytes.len() {
        if (bytes[i] == '$' || bytes[i] == '\\')
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
        {
            let g = (bytes[i + 1] as usize) - ('0' as usize);
            if let (Some(s), Some(e)) = (caps[g * 2], caps[g * 2 + 1]) {
                out.push_str(&haystack[offsets[s]..offsets[e]]);
            }
            i += 2;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
}
