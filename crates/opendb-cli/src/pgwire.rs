//! Lightweight PostgreSQL Wire Protocol v3.0 server for OpenDB (`opendb serve`).

use crate::repl::SqlAccumulator;
use opendb::{DataType, Database, Error, OutputColumn, Result, StatementResult, Value};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

const MAX_PG_PACKET: usize = 16 * 1024 * 1024;
const SSL_REQUEST_CODE: i32 = 80_877_103;
const CANCEL_REQUEST_CODE: i32 = 80_877_102;
const PROTOCOL_V3: i32 = 196_608;

const OID_BOOL: i32 = 16;
const OID_BYTEA: i32 = 17;
const OID_INT2: i32 = 21;
const OID_INT4: i32 = 23;
const OID_INT8: i32 = 20;
const OID_TEXT: i32 = 25;
const OID_FLOAT4: i32 = 700;
const OID_FLOAT8: i32 = 701;

type PgError = (&'static str, String);
type PgResult<T> = std::result::Result<T, PgError>;
type CompatResult = PgResult<Option<(Option<StatementResult>, &'static str)>>;

pub struct ServeConfig {
    pub host: String,
    pub port: u16,
    pub password: Option<String>,
}

struct PreparedPgStmt {
    translated_sql: String,
    param_map: Vec<usize>,
    param_oids: Vec<i32>,
}

struct PgPortal {
    stmt_name: String,
    params: Vec<Value>,
    cached: Option<(StatementResult, usize)>,
}

struct ConnState {
    in_tx: bool,
    tx_aborted: bool,
    statements: HashMap<String, PreparedPgStmt>,
    portals: HashMap<String, PgPortal>,
}

impl ConnState {
    fn new() -> Self {
        Self {
            in_tx: false,
            tx_aborted: false,
            statements: HashMap::new(),
            portals: HashMap::new(),
        }
    }

    fn ready_status(&self) -> u8 {
        if self.tx_aborted {
            b'E'
        } else if self.in_tx {
            b'T'
        } else {
            b'I'
        }
    }
}

pub fn serve(db: Database, cfg: ServeConfig) -> Result<()> {
    let listener = TcpListener::bind((cfg.host.as_str(), cfg.port))?;
    let local_addr = listener.local_addr()?;
    println!("OpenDB PGWire listening on {local_addr}");
    let _ = std::io::stdout().flush();

    let shared_db = Arc::new(Mutex::new(db));
    let expected_pw = cfg.password.map(Arc::new);
    let mut next_conn_id = 1i32;

    for incoming in listener.incoming() {
        let stream = match incoming {
            Ok(s) => s,
            Err(e) => {
                eprintln!("PGWire accept error: {e}");
                continue;
            }
        };
        let conn_id = next_conn_id;
        next_conn_id = next_conn_id.wrapping_add(1).max(1);
        let db_handle = shared_db.clone();
        let pw = expected_pw.clone();
        std::thread::spawn(move || {
            let _ = handle_connection(stream, db_handle, pw, conn_id);
        });
    }
    Ok(())
}

fn handle_connection(
    mut stream: TcpStream,
    shared_db: Arc<Mutex<Database>>,
    expected_pw: Option<Arc<String>>,
    conn_id: i32,
) -> Result<()> {
    let _ = stream.set_nodelay(true);

    // 1. Startup / SSL negotiation loop
    let _startup_params = loop {
        let Some((code, body)) = read_startup_packet(&mut stream)? else {
            return Ok(());
        };
        match code {
            SSL_REQUEST_CODE => {
                stream.write_all(b"N")?;
                stream.flush()?;
            }
            CANCEL_REQUEST_CODE => return Ok(()),
            PROTOCOL_V3 => break parse_startup_params(&body),
            _ => {
                send_error(
                    &mut stream,
                    "0A000",
                    "unsupported PostgreSQL protocol version",
                )?;
                stream.flush()?;
                return Ok(());
            }
        }
    };

    // 2. Authentication
    if let Some(expected) = expected_pw.as_deref() {
        send_auth_cleartext(&mut stream)?;
        stream.flush()?;
        let Some((tag, payload)) = read_frontend_message(&mut stream)? else {
            return Ok(());
        };
        if tag != b'p' {
            send_error(&mut stream, "08P01", "expected password response")?;
            stream.flush()?;
            return Ok(());
        }
        let supplied = c_str_from_slice(&payload)?;
        if supplied != expected.as_str() {
            send_error(&mut stream, "28P01", "password authentication failed")?;
            stream.flush()?;
            return Ok(());
        }
    }

    // 3. Startup completion packets
    send_auth_ok(&mut stream)?;
    for (k, v) in [
        ("server_version", "16.0 (OpenDB)"),
        ("client_encoding", "UTF8"),
        ("server_encoding", "UTF8"),
        ("standard_conforming_strings", "on"),
        ("DateStyle", "ISO, MDY"),
    ] {
        send_param_status(&mut stream, k, v)?;
    }
    send_backend_key_data(&mut stream, conn_id, conn_id.wrapping_mul(265_443_576))?;
    send_ready_for_query(&mut stream, b'I')?;
    stream.flush()?;

    // 4. Query / Extended Query message loop
    let mut state = ConnState::new();
    let res = run_message_loop(&mut stream, &shared_db, &mut state);

    // Ensure disconnected clients never leak an open transaction on shared DB.
    if state.in_tx {
        if let Ok(mut db) = shared_db.lock() {
            let _ = db.rollback();
        }
        state.in_tx = false;
    }
    res
}

fn run_message_loop(
    stream: &mut TcpStream,
    shared_db: &Arc<Mutex<Database>>,
    state: &mut ConnState,
) -> Result<()> {
    while let Some((tag, payload)) = read_frontend_message(stream)? {
        match tag {
            b'X' => break,
            b'Q' => {
                let sql = c_str_from_slice(&payload)?;
                handle_simple_query(stream, shared_db, state, sql)?;
                send_ready_for_query(stream, state.ready_status())?;
                stream.flush()?;
            }
            b'P' => {
                if let Err((code, msg)) = handle_parse(state, &payload) {
                    if state.in_tx {
                        state.tx_aborted = true;
                    }
                    send_error(stream, code, &msg)?;
                    drain_until_sync(stream)?;
                    send_ready_for_query(stream, state.ready_status())?;
                    stream.flush()?;
                } else {
                    send_simple_tag(stream, b'1')?;
                }
            }
            b'B' => {
                if let Err((code, msg)) = handle_bind(state, &payload) {
                    if state.in_tx {
                        state.tx_aborted = true;
                    }
                    send_error(stream, code, &msg)?;
                    drain_until_sync(stream)?;
                    send_ready_for_query(stream, state.ready_status())?;
                    stream.flush()?;
                } else {
                    send_simple_tag(stream, b'2')?;
                }
            }
            b'D' => {
                if let Err((code, msg)) = handle_describe(stream, shared_db, state, &payload) {
                    if state.in_tx {
                        state.tx_aborted = true;
                    }
                    send_error(stream, code, &msg)?;
                    drain_until_sync(stream)?;
                    send_ready_for_query(stream, state.ready_status())?;
                    stream.flush()?;
                }
            }
            b'E' => {
                if let Err((code, msg)) = handle_execute(stream, shared_db, state, &payload) {
                    if state.in_tx {
                        state.tx_aborted = true;
                    }
                    send_error(stream, code, &msg)?;
                    drain_until_sync(stream)?;
                    send_ready_for_query(stream, state.ready_status())?;
                    stream.flush()?;
                }
            }
            b'C' => {
                handle_close(state, &payload)?;
                send_simple_tag(stream, b'3')?;
            }
            b'H' => {
                stream.flush()?;
            }
            b'S' => {
                send_ready_for_query(stream, state.ready_status())?;
                stream.flush()?;
            }
            other => {
                send_error(
                    stream,
                    "0A000",
                    &format!("unsupported PGWire message tag '{}'", other as char),
                )?;
                send_ready_for_query(stream, state.ready_status())?;
                stream.flush()?;
            }
        }
    }
    Ok(())
}

fn drain_until_sync(stream: &mut TcpStream) -> Result<()> {
    while let Some((tag, _)) = read_frontend_message(stream)? {
        if tag == b'S' || tag == b'X' {
            break;
        }
    }
    Ok(())
}

fn split_statements(sql: &str) -> Vec<String> {
    let mut acc = SqlAccumulator::new();
    let mut out = Vec::new();
    for line in sql.lines() {
        out.extend(acc.push_line(line));
    }
    if let Some(tail) = acc.finish() {
        out.push(tail);
    }
    out
}

fn handle_compat_or_tx(db: &mut Database, state: &mut ConnState, stmt: &str) -> CompatResult {
    let trimmed = stmt.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_ascii_uppercase();

    if state.tx_aborted {
        if upper == "ROLLBACK" || upper == "ROLLBACK TRANSACTION" || upper == "ABORT" {
            let _ = db.rollback();
            state.in_tx = false;
            state.tx_aborted = false;
            return Ok(Some((None, "ROLLBACK")));
        }
        return Err((
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block"
                .into(),
        ));
    }

    if upper.starts_with("SET ") || upper.starts_with("RESET ") || upper.starts_with("DEALLOCATE ")
    {
        return Ok(Some((None, "SET")));
    }
    if upper == "SHOW SERVER_VERSION" {
        return Ok(Some((
            Some(single_text_result("server_version", "16.0 (OpenDB)")),
            "SHOW",
        )));
    }
    if upper == "SHOW TRANSACTION_ISOLATION" || upper == "SHOW TRANSACTION ISOLATION LEVEL" {
        return Ok(Some((
            Some(single_text_result("transaction_isolation", "serializable")),
            "SHOW",
        )));
    }
    if upper == "SELECT VERSION()" || upper == "SELECT VERSION ()" {
        return Ok(Some((
            Some(single_text_result("version", "PostgreSQL 16.0 (OpenDB)")),
            "SELECT 1",
        )));
    }
    if upper == "BEGIN" || upper == "BEGIN TRANSACTION" || upper == "START TRANSACTION" {
        db.begin().map_err(map_db_error)?;
        state.in_tx = db.in_transaction();
        return Ok(Some((None, "BEGIN")));
    }
    if upper == "COMMIT" || upper == "COMMIT TRANSACTION" || upper == "END" {
        db.commit().map_err(map_db_error)?;
        state.in_tx = db.in_transaction();
        return Ok(Some((None, "COMMIT")));
    }
    if upper == "ROLLBACK" || upper == "ROLLBACK TRANSACTION" || upper == "ABORT" {
        db.rollback().map_err(map_db_error)?;
        state.in_tx = db.in_transaction();
        return Ok(Some((None, "ROLLBACK")));
    }
    Ok(None)
}

fn single_text_result(col: &str, val: &str) -> StatementResult {
    StatementResult {
        columns: vec![OutputColumn {
            name: col.into(),
            data_type: DataType::Text,
            nullable: false,
        }],
        rows: vec![vec![Value::Text(val.into())]],
        affected_rows: 0,
        access_path: None,
    }
}

fn command_tag(sql: &str, res: &StatementResult) -> String {
    let trimmed = sql.trim_start();
    let first_word = trimmed
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    if !res.columns.is_empty() {
        return format!("SELECT {}", res.rows.len());
    }
    match first_word.as_str() {
        "INSERT" => format!("INSERT 0 {}", res.affected_rows),
        "UPDATE" => format!("UPDATE {}", res.affected_rows),
        "DELETE" => format!("DELETE {}", res.affected_rows),
        "CREATE" => "CREATE TABLE".into(),
        "DROP" => "DROP TABLE".into(),
        "ALTER" => "ALTER TABLE".into(),
        "BEGIN" | "START" => "BEGIN".into(),
        "COMMIT" | "END" => "COMMIT".into(),
        "ROLLBACK" => "ROLLBACK".into(),
        "CALL" => "CALL".into(),
        "COPY" => format!("COPY {}", res.affected_rows),
        _ => "OK".into(),
    }
}

fn execute_sql_on_db(
    shared_db: &Arc<Mutex<Database>>,
    state: &mut ConnState,
    sql: &str,
    params: &[Value],
) -> std::result::Result<(Option<StatementResult>, String), (&'static str, String)> {
    let mut db = shared_db
        .lock()
        .map_err(|_| ("XX000", "database mutex poisoned".to_string()))?;

    if params.is_empty()
        && let Some((opt_res, tag)) = handle_compat_or_tx(&mut db, state, sql)?
    {
        return Ok((opt_res, tag.to_string()));
    }
    if state.tx_aborted {
        return Err((
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block"
                .into(),
        ));
    }

    let exec_res = if params.is_empty() {
        db.execute(sql, &[])
    } else {
        let prepared = db.prepare(sql).map_err(map_db_error)?;
        db.execute_prepared(&prepared, params)
    };
    state.in_tx = db.in_transaction();
    match exec_res {
        Ok(res) => {
            let tag = command_tag(sql, &res);
            Ok((Some(res), tag))
        }
        Err(e) => {
            if state.in_tx {
                state.tx_aborted = true;
            }
            Err(map_db_error(e))
        }
    }
}

fn handle_simple_query(
    stream: &mut TcpStream,
    shared_db: &Arc<Mutex<Database>>,
    state: &mut ConnState,
    sql: &str,
) -> Result<()> {
    let stmts = split_statements(sql);
    if stmts.is_empty() {
        send_simple_tag(stream, b'I')?;
        return Ok(());
    }
    for stmt in stmts {
        match execute_sql_on_db(shared_db, state, &stmt, &[]) {
            Ok((Some(res), tag)) => {
                if !res.columns.is_empty() {
                    send_row_description(stream, &res.columns)?;
                    for row in &res.rows {
                        send_data_row(stream, row)?;
                    }
                }
                send_command_complete(stream, &tag)?;
            }
            Ok((None, tag)) => {
                send_command_complete(stream, &tag)?;
            }
            Err((code, msg)) => {
                send_error(stream, code, &msg)?;
                break;
            }
        }
    }
    Ok(())
}

fn handle_parse(
    state: &mut ConnState,
    payload: &[u8],
) -> std::result::Result<(), (&'static str, String)> {
    let (stmt_name, rest) = split_cstr(payload)?;
    let (raw_sql, mut rest) = split_cstr(rest)?;
    if rest.len() < 2 {
        return Err(("08P01", "truncated Parse parameter count".into()));
    }
    let count = u16::from_be_bytes([rest[0], rest[1]]) as usize;
    rest = &rest[2..];
    if rest.len() < count * 4 {
        return Err(("08P01", "truncated Parse parameter OIDs".into()));
    }
    let mut param_oids = Vec::with_capacity(count);
    for i in 0..count {
        let oid = i32::from_be_bytes(rest[i * 4..i * 4 + 4].try_into().expect("4"));
        param_oids.push(oid);
    }

    let (translated_sql, param_map) = translate_pg_params(raw_sql)?;
    state.statements.insert(
        stmt_name.to_string(),
        PreparedPgStmt {
            translated_sql,
            param_map,
            param_oids,
        },
    );
    Ok(())
}

fn handle_bind(
    state: &mut ConnState,
    payload: &[u8],
) -> std::result::Result<(), (&'static str, String)> {
    let (portal_name, rest) = split_cstr(payload)?;
    let (stmt_name, mut rest) = split_cstr(rest)?;
    let stmt = state.statements.get(stmt_name).ok_or((
        "26000",
        format!("prepared statement '{stmt_name}' does not exist"),
    ))?;

    let fmt_count = read_u16_be(&mut rest)? as usize;
    let mut fmts = Vec::with_capacity(fmt_count);
    for _ in 0..fmt_count {
        fmts.push(read_i16_be(&mut rest)?);
    }
    let val_count = read_u16_be(&mut rest)? as usize;
    let mut raw_params = Vec::with_capacity(val_count);
    for idx in 0..val_count {
        let fmt = match fmts.len() {
            0 => 0,
            1 => fmts[0],
            _ => *fmts.get(idx).unwrap_or(&0),
        };
        if fmt != 0 {
            return Err((
                "0A000",
                "only PostgreSQL text parameter format is supported".into(),
            ));
        }
        let len = read_i32_be(&mut rest)?;
        if len < 0 {
            raw_params.push(None);
        } else {
            let ulen = len as usize;
            if rest.len() < ulen {
                return Err(("08P01", "truncated Bind parameter value".into()));
            }
            let bytes = &rest[..ulen];
            rest = &rest[ulen..];
            raw_params.push(Some(bytes.to_vec()));
        }
    }
    let res_fmt_count = read_u16_be(&mut rest)? as usize;
    for _ in 0..res_fmt_count {
        let rf = read_i16_be(&mut rest)?;
        if rf != 0 {
            return Err((
                "0A000",
                "only PostgreSQL text result format is supported".into(),
            ));
        }
    }

    let mut mapped_values = Vec::with_capacity(stmt.param_map.len());
    for &pg_idx in &stmt.param_map {
        let oid = stmt.param_oids.get(pg_idx).copied().unwrap_or(0);
        let raw_opt = raw_params
            .get(pg_idx)
            .ok_or(("08P01", format!("missing bound parameter ${}", pg_idx + 1)))?;
        let val = parse_pg_param(raw_opt.as_deref(), oid)?;
        mapped_values.push(val);
    }

    state.portals.insert(
        portal_name.to_string(),
        PgPortal {
            stmt_name: stmt_name.to_string(),
            params: mapped_values,
            cached: None,
        },
    );
    Ok(())
}

fn handle_describe(
    stream: &mut TcpStream,
    shared_db: &Arc<Mutex<Database>>,
    state: &mut ConnState,
    payload: &[u8],
) -> std::result::Result<(), (&'static str, String)> {
    if payload.is_empty() {
        return Err(("08P01", "empty Describe message".into()));
    }
    let kind = payload[0];
    let (name, _) = split_cstr(&payload[1..])?;
    let (sql, oids, max_idx) = match kind {
        b'S' => {
            let stmt = state.statements.get(name).ok_or((
                "26000",
                format!("prepared statement '{name}' does not exist"),
            ))?;
            let max_idx = stmt.param_map.iter().copied().max().map_or(0, |m| m + 1);
            (
                stmt.translated_sql.clone(),
                stmt.param_oids.clone(),
                max_idx,
            )
        }
        b'P' => {
            let portal = state
                .portals
                .get(name)
                .ok_or(("34000", format!("portal '{name}' does not exist")))?;
            let stmt = state.statements.get(&portal.stmt_name).ok_or((
                "26000",
                format!("prepared statement '{}' does not exist", portal.stmt_name),
            ))?;
            (stmt.translated_sql.clone(), stmt.param_oids.clone(), 0)
        }
        _ => return Err(("08P01", "invalid Describe target".into())),
    };

    if kind == b'S' {
        let n_params = oids.len().max(max_idx);
        let mut p_oids = Vec::with_capacity(n_params);
        for i in 0..n_params {
            p_oids.push(oids.get(i).copied().unwrap_or(0));
        }
        send_param_description(stream, &p_oids).map_err(map_io_err)?;
    }

    let mut db = shared_db
        .lock()
        .map_err(|_| ("XX000", "database mutex poisoned".to_string()))?;
    let probe_params = vec![Value::Null; max_idx.max(oids.len())];
    match db.describe_sql(&sql, &probe_params) {
        Ok(res) if !res.columns.is_empty() => {
            send_row_description(stream, &res.columns).map_err(map_io_err)?;
        }
        Ok(_) => send_simple_tag(stream, b'n').map_err(map_io_err)?,
        Err(_) => send_simple_tag(stream, b'n').map_err(map_io_err)?,
    }
    Ok(())
}

fn handle_execute(
    stream: &mut TcpStream,
    shared_db: &Arc<Mutex<Database>>,
    state: &mut ConnState,
    payload: &[u8],
) -> std::result::Result<(), (&'static str, String)> {
    let (portal_name, mut rest) = split_cstr(payload)?;
    let max_rows = read_i32_be(&mut rest)?;
    let limit = if max_rows <= 0 {
        usize::MAX
    } else {
        max_rows as usize
    };

    let (stmt_name, params, cached_opt) = {
        let portal = state
            .portals
            .get_mut(portal_name)
            .ok_or(("34000", format!("portal '{portal_name}' does not exist")))?;
        (
            portal.stmt_name.clone(),
            portal.params.clone(),
            portal.cached.take(),
        )
    };
    let sql = state
        .statements
        .get(&stmt_name)
        .ok_or((
            "26000",
            format!("prepared statement '{stmt_name}' does not exist"),
        ))?
        .translated_sql
        .clone();

    if sql.trim().is_empty() {
        send_simple_tag(stream, b'I').map_err(map_io_err)?;
        return Ok(());
    }
    let (res, mut cursor) = match cached_opt {
        Some((res, pos)) => (res, pos),
        None => {
            let (opt_res, tag) = execute_sql_on_db(shared_db, state, &sql, &params)?;
            let Some(res) = opt_res else {
                send_command_complete(stream, &tag).map_err(map_io_err)?;
                return Ok(());
            };
            (res, 0usize)
        }
    };

    if res.columns.is_empty() {
        let tag = command_tag(&sql, &res);
        send_command_complete(stream, &tag).map_err(map_io_err)?;
        return Ok(());
    }

    let end = cursor.saturating_add(limit).min(res.rows.len());
    for row in &res.rows[cursor..end] {
        send_data_row(stream, row).map_err(map_io_err)?;
    }
    cursor = end;
    if cursor < res.rows.len() {
        if let Some(portal) = state.portals.get_mut(portal_name) {
            portal.cached = Some((res, cursor));
        }
        send_simple_tag(stream, b's').map_err(map_io_err)?;
    } else {
        let tag = command_tag(&sql, &res);
        send_command_complete(stream, &tag).map_err(map_io_err)?;
    }
    Ok(())
}

fn handle_close(state: &mut ConnState, payload: &[u8]) -> Result<()> {
    if payload.is_empty() {
        return Err(Error::Invalid("empty Close message".into()));
    }
    let kind = payload[0];
    let name = c_str_from_slice(&payload[1..])?;
    match kind {
        b'S' => {
            state.statements.remove(name);
        }
        b'P' => {
            state.portals.remove(name);
        }
        _ => {}
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Parsing & Parameter Translation
// ---------------------------------------------------------------------------

fn translate_pg_params(
    sql: &str,
) -> std::result::Result<(String, Vec<usize>), (&'static str, String)> {
    let mut out = String::with_capacity(sql.len());
    let mut param_map = Vec::new();
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut block_depth = 0usize;

    while i < bytes.len() {
        if block_depth > 0 {
            if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                out.push_str("*/");
                block_depth -= 1;
                i += 2;
                continue;
            }
            let ch = sql[i..].chars().next().expect("valid utf8");
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        if in_single {
            let ch = sql[i..].chars().next().expect("valid utf8");
            out.push(ch);
            if ch == '\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += ch.len_utf8();
            continue;
        }
        if in_double {
            let ch = sql[i..].chars().next().expect("valid utf8");
            out.push(ch);
            if ch == '"' {
                if bytes.get(i + 1) == Some(&b'"') {
                    out.push('"');
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += ch.len_utf8();
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            while i < bytes.len() && bytes[i] != b'\n' {
                let ch = sql[i..].chars().next().expect("valid utf8");
                out.push(ch);
                i += ch.len_utf8();
            }
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            out.push_str("/*");
            block_depth += 1;
            i += 2;
            continue;
        }
        if bytes[i] == b'\'' {
            in_single = true;
            out.push('\'');
            i += 1;
            continue;
        }
        if bytes[i] == b'"' {
            in_double = true;
            out.push('"');
            i += 1;
            continue;
        }
        if bytes[i] == b'$'
            && let Some(&d) = bytes.get(i + 1)
            && d.is_ascii_digit()
        {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            let num: usize = sql[start..end]
                .parse()
                .map_err(|_| ("42601", "invalid PostgreSQL parameter index".to_string()))?;
            if num == 0 {
                return Err(("42601", "PostgreSQL parameters start at $1".into()));
            }
            out.push('?');
            param_map.push(num - 1);
            i = end;
            continue;
        }
        let ch = sql[i..].chars().next().expect("valid utf8");
        out.push(ch);
        i += ch.len_utf8();
    }
    Ok((out, param_map))
}

fn parse_pg_param(
    raw: Option<&[u8]>,
    oid: i32,
) -> std::result::Result<Value, (&'static str, String)> {
    let Some(bytes) = raw else {
        return Ok(Value::Null);
    };
    let s = std::str::from_utf8(bytes)
        .map_err(|_| ("22P02", "parameter is not valid UTF-8".to_string()))?;
    match oid {
        OID_BOOL => match s.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "1" => Ok(Value::Boolean(true)),
            "f" | "false" | "0" => Ok(Value::Boolean(false)),
            _ => Err(("22P02", format!("invalid boolean literal '{s}'"))),
        },
        OID_INT2 | OID_INT4 | OID_INT8 => s
            .trim()
            .parse::<i64>()
            .map(Value::Integer)
            .map_err(|_| ("22P02", format!("invalid integer literal '{s}'"))),
        OID_FLOAT4 | OID_FLOAT8 => s
            .trim()
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|_| ("22P02", format!("invalid float literal '{s}'"))),
        OID_BYTEA => decode_pg_hex_bytea(s),
        OID_TEXT => Ok(Value::Text(s.to_string())),
        _ => {
            // Unspecified OID (0): pragmatic inference preserving leading-zero strings cleanly.
            let t = s.trim();
            if t == "true" || t == "false" {
                return Ok(Value::Boolean(t == "true"));
            }
            if let Some(hex) = t.strip_prefix("\\x")
                && hex.len() % 2 == 0
                && hex.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return decode_pg_hex_bytea(t);
            }
            let is_canonical_int = !t.is_empty() && {
                let digits = t.strip_prefix('-').unwrap_or(t);
                !digits.is_empty()
                    && digits.bytes().all(|b| b.is_ascii_digit())
                    && (digits == "0" || !digits.starts_with('0'))
            };
            if is_canonical_int && let Ok(i) = t.parse::<i64>() {
                return Ok(Value::Integer(i));
            }
            if t.contains('.')
                && let Ok(f) = t.parse::<f64>()
                && f.is_finite()
            {
                return Ok(Value::Float(f));
            }
            Ok(Value::Text(s.to_string()))
        }
    }
}

fn decode_pg_hex_bytea(s: &str) -> std::result::Result<Value, (&'static str, String)> {
    let hex = s
        .strip_prefix("\\x")
        .ok_or(("22P02", "expected \\x hex bytea format".to_string()))?;
    if !hex.len().is_multiple_of(2) {
        return Err(("22P02", "odd-length hex bytea literal".into()));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let (pairs, _) = hex.as_bytes().as_chunks::<2>();
    for pair in pairs {
        let str_pair = std::str::from_utf8(pair).map_err(|_| ("22P02", "bad hex".to_string()))?;
        let byte = u8::from_str_radix(str_pair, 16)
            .map_err(|_| ("22P02", "invalid hex digit in bytea".to_string()))?;
        out.push(byte);
    }
    Ok(Value::Blob(out))
}

fn map_db_error(e: Error) -> (&'static str, String) {
    let code = match &e {
        Error::Locked => "55P03",
        Error::Corrupt(_) => "XX001",
        Error::Unsupported(_) => "0A000",
        Error::Cancelled => "57014",
        Error::Io(_) => "58030",
        Error::Invalid(msg) if msg.contains("unique") || msg.contains("duplicate") => "23505",
        Error::Invalid(msg) if msg.contains("foreign key") => "23503",
        Error::Invalid(msg) if msg.contains("NOT NULL") || msg.contains("NULL") => "23502",
        Error::Invalid(_) => "42000",
    };
    (code, e.to_string())
}

fn map_io_err(e: Error) -> (&'static str, String) {
    ("08006", e.to_string())
}

// ---------------------------------------------------------------------------
// Low-level Wire Read / Write Helpers
// ---------------------------------------------------------------------------

fn read_startup_packet(stream: &mut TcpStream) -> Result<Option<(i32, Vec<u8>)>> {
    let mut len_buf = [0u8; 4];
    match stream.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let total_len = i32::from_be_bytes(len_buf);
    if total_len < 8 || total_len as usize > MAX_PG_PACKET {
        return Err(Error::Invalid("invalid PGWire startup length".into()));
    }
    let mut code_buf = [0u8; 4];
    stream.read_exact(&mut code_buf)?;
    let code = i32::from_be_bytes(code_buf);
    let mut body = vec![0u8; total_len as usize - 8];
    stream.read_exact(&mut body)?;
    Ok(Some((code, body)))
}

fn parse_startup_params(body: &[u8]) -> Vec<(String, String)> {
    let mut params = Vec::new();
    let mut parts = body.split(|&b| b == 0);
    while let Some(k) = parts.next() {
        if k.is_empty() {
            break;
        }
        let v = parts.next().unwrap_or(&[]);
        params.push((
            String::from_utf8_lossy(k).into_owned(),
            String::from_utf8_lossy(v).into_owned(),
        ));
    }
    params
}

fn read_frontend_message(stream: &mut TcpStream) -> Result<Option<(u8, Vec<u8>)>> {
    let mut hdr = [0u8; 5];
    match stream.read_exact(&mut hdr) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let tag = hdr[0];
    let len = i32::from_be_bytes(hdr[1..5].try_into().expect("4"));
    if len < 4 || len as usize > MAX_PG_PACKET {
        return Err(Error::Invalid("invalid PGWire message length".into()));
    }
    let mut payload = vec![0u8; len as usize - 4];
    stream.read_exact(&mut payload)?;
    Ok(Some((tag, payload)))
}

fn c_str_from_slice(slice: &[u8]) -> Result<&str> {
    let end = slice.iter().position(|&b| b == 0).unwrap_or(slice.len());
    std::str::from_utf8(&slice[..end]).map_err(|_| Error::Invalid("invalid UTF-8 string".into()))
}

fn split_cstr(slice: &[u8]) -> std::result::Result<(&str, &[u8]), (&'static str, String)> {
    let nul = slice.iter().position(|&b| b == 0).ok_or((
        "08P01",
        "missing NUL terminator in PGWire packet".to_string(),
    ))?;
    let s = std::str::from_utf8(&slice[..nul])
        .map_err(|_| ("22P02", "invalid UTF-8 string in PGWire packet".to_string()))?;
    Ok((s, &slice[nul + 1..]))
}

fn read_u16_be(slice: &mut &[u8]) -> std::result::Result<u16, (&'static str, String)> {
    if slice.len() < 2 {
        return Err(("08P01", "truncated u16 in PGWire packet".into()));
    }
    let v = u16::from_be_bytes([slice[0], slice[1]]);
    *slice = &slice[2..];
    Ok(v)
}

fn read_i16_be(slice: &mut &[u8]) -> std::result::Result<i16, (&'static str, String)> {
    Ok(read_u16_be(slice)? as i16)
}

fn read_i32_be(slice: &mut &[u8]) -> std::result::Result<i32, (&'static str, String)> {
    if slice.len() < 4 {
        return Err(("08P01", "truncated i32 in PGWire packet".into()));
    }
    let v = i32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]);
    *slice = &slice[4..];
    Ok(v)
}

fn write_msg(stream: &mut TcpStream, tag: u8, body: &[u8]) -> Result<()> {
    let len = i32::try_from(4 + body.len())
        .map_err(|_| Error::Invalid("PGWire packet length overflow".into()))?;
    let mut hdr = [0u8; 5];
    hdr[0] = tag;
    hdr[1..5].copy_from_slice(&len.to_be_bytes());
    stream.write_all(&hdr)?;
    stream.write_all(body)?;
    Ok(())
}

fn send_simple_tag(stream: &mut TcpStream, tag: u8) -> Result<()> {
    write_msg(stream, tag, &[])
}

fn send_auth_ok(stream: &mut TcpStream) -> Result<()> {
    write_msg(stream, b'R', &0i32.to_be_bytes())
}

fn send_auth_cleartext(stream: &mut TcpStream) -> Result<()> {
    write_msg(stream, b'R', &3i32.to_be_bytes())
}

fn send_param_status(stream: &mut TcpStream, name: &str, value: &str) -> Result<()> {
    let mut body = Vec::with_capacity(name.len() + value.len() + 2);
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(value.as_bytes());
    body.push(0);
    write_msg(stream, b'S', &body)
}

fn send_backend_key_data(stream: &mut TcpStream, pid: i32, secret: i32) -> Result<()> {
    let mut body = [0u8; 8];
    body[..4].copy_from_slice(&pid.to_be_bytes());
    body[4..].copy_from_slice(&secret.to_be_bytes());
    write_msg(stream, b'K', &body)
}

fn send_ready_for_query(stream: &mut TcpStream, status: u8) -> Result<()> {
    write_msg(stream, b'Z', &[status])
}

fn send_command_complete(stream: &mut TcpStream, tag: &str) -> Result<()> {
    let mut body = Vec::with_capacity(tag.len() + 1);
    body.extend_from_slice(tag.as_bytes());
    body.push(0);
    write_msg(stream, b'C', &body)
}

fn send_error(stream: &mut TcpStream, code: &str, message: &str) -> Result<()> {
    let mut body = Vec::with_capacity(16 + code.len() + message.len());
    body.push(b'S');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'C');
    body.extend_from_slice(code.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(message.as_bytes());
    body.push(0);
    body.push(0);
    write_msg(stream, b'E', &body)
}

fn pg_oid_and_size(ty: DataType) -> (i32, i16) {
    match ty {
        DataType::Boolean => (OID_BOOL, 1),
        DataType::Integer => (OID_INT8, 8),
        DataType::Float => (OID_FLOAT8, 8),
        DataType::Blob => (OID_BYTEA, -1),
        DataType::Text => (OID_TEXT, -1),
    }
}

fn send_param_description(stream: &mut TcpStream, oids: &[i32]) -> Result<()> {
    let mut body = Vec::with_capacity(2 + oids.len() * 4);
    body.extend_from_slice(&(oids.len() as i16).to_be_bytes());
    for &oid in oids {
        body.extend_from_slice(&oid.to_be_bytes());
    }
    write_msg(stream, b't', &body)
}

fn send_row_description(stream: &mut TcpStream, columns: &[OutputColumn]) -> Result<()> {
    let mut body = Vec::with_capacity(2 + columns.len() * 32);
    body.extend_from_slice(&(columns.len() as i16).to_be_bytes());
    for col in columns {
        body.extend_from_slice(col.name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_be_bytes()); // table OID
        body.extend_from_slice(&0i16.to_be_bytes()); // attr num
        let (oid, size) = pg_oid_and_size(col.data_type);
        body.extend_from_slice(&oid.to_be_bytes());
        body.extend_from_slice(&size.to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes()); // type mod
        body.extend_from_slice(&0i16.to_be_bytes()); // format = text
    }
    write_msg(stream, b'T', &body)
}

fn send_data_row(stream: &mut TcpStream, row: &[Value]) -> Result<()> {
    let mut body = Vec::with_capacity(2 + row.len() * 12);
    body.extend_from_slice(&(row.len() as i16).to_be_bytes());
    for val in row {
        match val {
            Value::Null => body.extend_from_slice(&(-1i32).to_be_bytes()),
            Value::Boolean(b) => {
                body.extend_from_slice(&1i32.to_be_bytes());
                body.push(if *b { b't' } else { b'f' });
            }
            Value::Integer(i) => {
                let s = i.to_string();
                body.extend_from_slice(&(s.len() as i32).to_be_bytes());
                body.extend_from_slice(s.as_bytes());
            }
            Value::Float(f) => {
                let s = format!("{f}");
                body.extend_from_slice(&(s.len() as i32).to_be_bytes());
                body.extend_from_slice(s.as_bytes());
            }
            Value::Text(s) => {
                body.extend_from_slice(&(s.len() as i32).to_be_bytes());
                body.extend_from_slice(s.as_bytes());
            }
            Value::Blob(bytes) => {
                let mut hex = String::with_capacity(2 + bytes.len() * 2);
                hex.push_str("\\x");
                for b in bytes {
                    use std::fmt::Write as _;
                    let _ = write!(hex, "{b:02x}");
                }
                body.extend_from_slice(&(hex.len() as i32).to_be_bytes());
                body.extend_from_slice(hex.as_bytes());
            }
        }
    }
    write_msg(stream, b'D', &body)
}
