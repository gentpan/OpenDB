use opendb::{Database, MigrationOptions, MigrationSource, Value};
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("opendb-p1-{prefix}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[test]
fn mysqldump_full_fidelity_and_child_before_parent() {
    let dir = TempDir::new("mysqldump");
    let dump_path = dir.path.join("shop_dump.sql");

    // Note child table `orders` appears BEFORE parent `users` (classic SET FOREIGN_KEY_CHECKS=0 dump)
    let dump = r#"-- MySQL dump 10.13  Distrib 8.0.36, for Linux (x86_64)
/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;
/*!40014 SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS, FOREIGN_KEY_CHECKS=0 */;

DROP TABLE IF EXISTS `orders`;
CREATE TABLE `orders` (
  `oid` bigint NOT NULL AUTO_INCREMENT,
  `user_id` int NOT NULL,
  `amount` decimal(12,2) NOT NULL CHECK (`amount` > 0),
  `payload` varbinary(64) DEFAULT NULL,
  `note` text,
  PRIMARY KEY (`oid`),
  KEY `idx_orders_user` (`user_id`, `amount` DESC),
  FULLTEXT KEY `ft_orders_note` (`note`),
  CONSTRAINT `fk_orders_user` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB AUTO_INCREMENT=12 DEFAULT CHARSET=utf8mb4;

LOCK TABLES `orders` WRITE;
/*!40000 ALTER TABLE `orders` DISABLE KEYS */;
INSERT INTO `orders` VALUES (10,1,25.50,_binary 0x00ff,'line1\nline2\t\'quoted\' \"dbl\" \\'),(11,2,40.00,X'deadbeef',NULL);
/*!40000 ALTER TABLE `orders` ENABLE KEYS */;
UNLOCK TABLES;

DROP TABLE IF EXISTS `users`;
CREATE TABLE `users` (
  `id` int NOT NULL AUTO_INCREMENT,
  `email` varchar(255) NOT NULL,
  `active` tinyint(1) NOT NULL DEFAULT 1,
  `hits` bigint unsigned NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_users_email` (`email`)
) ENGINE=InnoDB AUTO_INCREMENT=105 DEFAULT CHARSET=utf8mb4;

LOCK TABLES `users` WRITE;
INSERT INTO `users` (`id`, `email`, `active`, `hits`) VALUES (1,'alice@example.com',1,999),(2,'bob@example.com',0,42);
UNLOCK TABLES;

/*!50001 CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY DEFINER VIEW `v_user_spend` AS select `u`.`email` AS `email`, sum(`o`.`amount`) AS `total` from `users` `u` join `orders` `o` on `u`.`id` = `o`.`user_id` group by `u`.`email` */;

DELIMITER ;;
/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`localhost`*/ /*!50003 TRIGGER `tr_orders_ai` AFTER INSERT ON `orders` FOR EACH ROW BEGIN INSERT INTO `users`(`email`) VALUES ('ignored'); END */;;
DELIMITER ;
"#;

    fs::write(&dump_path, dump).unwrap();
    let src_str = dump_path.to_str().unwrap();

    // 1. Dry-run assessment via Auto detection
    let dry = Database::assess_source(
        src_str,
        MigrationSource::Auto,
        &MigrationOptions::new().dry_run(true),
    )
    .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.tables, vec![("users".into(), 2), ("orders".into(), 2)]);
    assert_eq!(dry.indexes, vec!["idx_orders_user".to_string()]);
    assert_eq!(dry.views, vec!["v_user_spend".to_string()]);
    assert!(dry.sequences.contains(&("users".into(), 104)));
    assert!(
        dry.warnings
            .iter()
            .any(|w| w.object_type == "type" && w.message.contains("BIGINT UNSIGNED"))
    );
    assert!(
        dry.warnings
            .iter()
            .any(|w| w.object_type == "index" && w.object_name == "ft_orders_note")
    );
    assert!(dry.warnings.iter().any(|w| w.object_type == "trigger"));

    // 2. Full migration with --verify + --batch-size 1
    let odb_path = dir.path.join("shop.odb");
    let mut db = Database::create(&odb_path).unwrap();
    let rep = db
        .migrate_source(
            src_str,
            MigrationSource::Auto,
            &MigrationOptions::new().verify(true).batch_size(1),
        )
        .unwrap();
    assert!(!rep.dry_run);
    assert_eq!(rep.total_rows(), 4);
    assert_eq!(rep.verified.len(), 2);
    assert!(rep.verified.iter().all(|v| v.matched));
    assert_eq!(
        rep.sequences,
        vec![("users".into(), 104), ("orders".into(), 11)]
    );

    // Check deserialized rows, escapes, binary blobs, booleans
    let order_rows = db
        .execute(
            "SELECT oid, user_id, amount, payload, note FROM orders ORDER BY oid",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(
        order_rows,
        vec![
            vec![
                Value::Integer(10),
                Value::Integer(1),
                Value::Float(25.5),
                Value::Blob(vec![0x00, 0xff]),
                Value::Text("line1\nline2\t'quoted' \"dbl\" \\".into()),
            ],
            vec![
                Value::Integer(11),
                Value::Integer(2),
                Value::Float(40.0),
                Value::Blob(vec![0xde, 0xad, 0xbe, 0xef]),
                Value::Null,
            ],
        ]
    );

    // Next AUTO_INCREMENT insert on users allocates id = 105 and applies boolean/bigint defaults
    let ins = db
        .execute(
            "INSERT INTO users(email) VALUES ('carol@example.com') RETURNING id, active, hits",
            &[],
        )
        .unwrap();
    assert_eq!(
        ins.rows,
        vec![vec![
            Value::Integer(105),
            Value::Boolean(true),
            Value::Integer(0),
        ]]
    );

    // View & ON DELETE CASCADE
    let view_rows = db
        .execute("SELECT email, total FROM v_user_spend ORDER BY email", &[])
        .unwrap()
        .rows;
    assert_eq!(
        view_rows,
        vec![
            vec![Value::Text("alice@example.com".into()), Value::Float(25.5)],
            vec![Value::Text("bob@example.com".into()), Value::Float(40.0)],
        ]
    );
    db.execute("DELETE FROM users WHERE id = 1", &[]).unwrap();
    let rem = db.execute("SELECT COUNT(*) FROM orders", &[]).unwrap().rows;
    assert_eq!(rem, vec![vec![Value::Integer(1)]]);
    db.close().unwrap();

    // 3. Table filter --tables orders drops missing parent FK gracefully with warning
    let mut mem = Database::open_in_memory().unwrap();
    let filt = mem
        .migrate_source(
            src_str,
            MigrationSource::Mysql,
            &MigrationOptions::new()
                .tables(vec!["orders".into()])
                .no_views_compat(),
        )
        .unwrap();
    assert_eq!(filt.tables, vec![("orders".into(), 2)]);
    assert!(filt.warnings.iter().any(|w| w.object_type == "foreign_key"));
    mem.close().unwrap();
}

trait OptExt {
    fn no_views_compat(self) -> Self;
}
impl OptExt for MigrationOptions {
    fn no_views_compat(self) -> Self {
        self.include_views(false)
    }
}

#[test]
fn pg_dump_copy_stdin_and_alter_constraints() {
    let dir = TempDir::new("pgdump");
    let dump_path = dir.path.join("ledger_pg.sql");

    // Realistic pg_dump plain text with COPY FROM stdin (child before parent!),
    // ALTER TABLE ADD CONSTRAINT, OWNED BY sequences, setval(true & false), GIN index skip,
    // and dollar-quoted PL/pgSQL function.
    let dump = r#"--
-- PostgreSQL database dump
--
SET statement_timeout = 0;
SELECT pg_catalog.set_config('search_path', '', false);

CREATE FUNCTION public.fn_audit_noop() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO audit_logs(msg) VALUES ('semi;inside;dollar');
    RETURN NEW;
END;
$$;

CREATE TABLE public.invoices (
    iid integer NOT NULL,
    acct_id integer NOT NULL,
    amt numeric(10,2) NOT NULL CHECK (amt > 0)
);

CREATE SEQUENCE public.accounts_id_seq
    START WITH 1
    INCREMENT BY 1;

CREATE TABLE public.accounts (
    id integer NOT NULL,
    code text NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    payload bytea
);

ALTER TABLE ONLY public.accounts ALTER COLUMN id SET DEFAULT nextval('public.accounts_id_seq'::regclass);
ALTER SEQUENCE public.accounts_id_seq OWNED BY public.accounts.id;

CREATE TABLE public.audit_logs (
    lid bigserial PRIMARY KEY,
    msg text NOT NULL
);

COPY public.invoices (iid, acct_id, amt) FROM stdin;
100	1	19.50
101	2	81.25
\.

COPY public.accounts (id, code, enabled, payload) FROM stdin;
1	ACCT-A	t	\\xdeadbeef
2	ACCT-B\twith\\slash\nline	f	\N
\.

INSERT INTO public.audit_logs (lid, msg) VALUES (10, E'escaped\\nline\\t''ok''');

ALTER TABLE ONLY public.accounts ADD CONSTRAINT accounts_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.accounts ADD CONSTRAINT accounts_code_key UNIQUE (code);
ALTER TABLE ONLY public.invoices ADD CONSTRAINT invoices_pkey PRIMARY KEY (iid);
ALTER TABLE ONLY public.invoices ADD CONSTRAINT invoices_acct_fk FOREIGN KEY (acct_id) REFERENCES public.accounts(id) ON DELETE CASCADE;

CREATE INDEX idx_invoices_big ON public.invoices USING btree (acct_id, amt DESC) WHERE (amt > 10);
CREATE INDEX idx_accounts_gin ON public.accounts USING gin (code);

CREATE VIEW public.v_acct_spend AS
    SELECT a.code, SUM(i.amt) AS total
    FROM public.accounts a
    JOIN public.invoices i ON a.id = i.acct_id
    GROUP BY a.code;

SELECT pg_catalog.setval('public.accounts_id_seq', 50, true);
SELECT pg_catalog.setval('public.audit_logs_id_seq', 20, false);
"#;

    fs::write(&dump_path, dump).unwrap();
    let src_str = dump_path.to_str().unwrap();

    let dry = Database::assess_source(
        src_str,
        MigrationSource::Auto,
        &MigrationOptions::new().dry_run(true),
    )
    .unwrap();
    assert_eq!(
        dry.tables,
        vec![
            ("accounts".into(), 2),
            ("audit_logs".into(), 1),
            ("invoices".into(), 2),
        ]
    );
    assert_eq!(dry.indexes, vec!["idx_invoices_big".to_string()]);
    assert_eq!(dry.views, vec!["v_acct_spend".to_string()]);
    assert!(
        dry.warnings
            .iter()
            .any(|w| w.object_type == "function" && w.object_name.contains("fn_audit_noop"))
    );
    assert!(
        dry.warnings
            .iter()
            .any(|w| w.object_type == "index" && w.object_name == "idx_accounts_gin")
    );

    let odb_path = dir.path.join("ledger.odb");
    let mut db = Database::create(&odb_path).unwrap();
    let rep = db
        .migrate_source(
            src_str,
            MigrationSource::Auto,
            &MigrationOptions::new().verify(true).batch_size(1),
        )
        .unwrap();
    assert_eq!(rep.total_rows(), 5);
    assert_eq!(rep.verified.len(), 3);
    assert!(rep.verified.iter().all(|v| v.matched));
    // accounts setval(..., 50, true) -> next is 51; audit_logs bigserial didn't match default seq name `audit_logs_lid_seq` vs `audit_logs_id_seq` -> check both!
    assert!(rep.sequences.contains(&("accounts".into(), 50)));

    let accts = db
        .execute(
            "SELECT id, code, enabled, payload FROM accounts ORDER BY id",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(
        accts,
        vec![
            vec![
                Value::Integer(1),
                Value::Text("ACCT-A".into()),
                Value::Boolean(true),
                Value::Blob(vec![0xde, 0xad, 0xbe, 0xef]),
            ],
            vec![
                Value::Integer(2),
                Value::Text("ACCT-B\twith\\slash\nline".into()),
                Value::Boolean(false),
                Value::Null,
            ],
        ]
    );

    let logs = db
        .execute("SELECT lid, msg FROM audit_logs", &[])
        .unwrap()
        .rows;
    assert_eq!(
        logs,
        vec![vec![
            Value::Integer(10),
            Value::Text("escaped\nline\t'ok'".into()),
        ]]
    );

    let next_acct = db
        .execute(
            "INSERT INTO accounts(code) VALUES ('ACCT-C') RETURNING id, enabled",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(
        next_acct,
        vec![vec![Value::Integer(51), Value::Boolean(true)]]
    );

    let vrows = db
        .execute("SELECT code, total FROM v_acct_spend ORDER BY code", &[])
        .unwrap()
        .rows;
    assert_eq!(
        vrows,
        vec![
            vec![Value::Text("ACCT-A".into()), Value::Float(19.5)],
            vec![
                Value::Text("ACCT-B\twith\\slash\nline".into()),
                Value::Float(81.25)
            ],
        ]
    );

    db.execute("DELETE FROM accounts WHERE id = 1", &[])
        .unwrap();
    let rem = db
        .execute("SELECT COUNT(*) FROM invoices", &[])
        .unwrap()
        .rows;
    assert_eq!(rem, vec![vec![Value::Integer(1)]]);
    db.close().unwrap();
}

// ---------------------------------------------------------------------------
// Minimal Test Crypto Helpers (for independent Mock MySQL & PGWire servers)
// ---------------------------------------------------------------------------

mod mock_crypto {
    pub fn sha1(data: &[u8]) -> [u8; 20] {
        let mut msg = data.to_vec();
        msg.push(0x80);
        while msg.len() % 64 != 56 {
            msg.push(0);
        }
        msg.extend_from_slice(&((data.len() as u64) * 8).to_be_bytes());
        let (mut h0, mut h1, mut h2, mut h3, mut h4) = (
            0x6745_2301u32,
            0xefcd_ab89u32,
            0x98ba_dcfeu32,
            0x1032_5476u32,
            0xc3d2_e1f0u32,
        );
        for c in msg.as_chunks::<64>().0 {
            let mut w = [0u32; 80];
            for i in 0..16 {
                w[i] = u32::from_be_bytes(c[i * 4..i * 4 + 4].try_into().unwrap());
            }
            for i in 16..80 {
                w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
            }
            let (mut a, mut b, mut cc, mut d, mut e) = (h0, h1, h2, h3, h4);
            for (i, &wi) in w.iter().enumerate() {
                let (f, k) = match i {
                    0..=19 => ((b & cc) | ((!b) & d), 0x5a82_7999u32),
                    20..=39 => (b ^ cc ^ d, 0x6ed9_eba1u32),
                    40..=59 => ((b & cc) | (b & d) | (cc & d), 0x8f1b_bcdcu32),
                    _ => (b ^ cc ^ d, 0xca62_c1d6u32),
                };
                let tmp = a
                    .rotate_left(5)
                    .wrapping_add(f)
                    .wrapping_add(e)
                    .wrapping_add(k)
                    .wrapping_add(wi);
                e = d;
                d = cc;
                cc = b.rotate_left(30);
                b = a;
                a = tmp;
            }
            h0 = h0.wrapping_add(a);
            h1 = h1.wrapping_add(b);
            h2 = h2.wrapping_add(cc);
            h3 = h3.wrapping_add(d);
            h4 = h4.wrapping_add(e);
        }
        let mut out = [0u8; 20];
        out[0..4].copy_from_slice(&h0.to_be_bytes());
        out[4..8].copy_from_slice(&h1.to_be_bytes());
        out[8..12].copy_from_slice(&h2.to_be_bytes());
        out[12..16].copy_from_slice(&h3.to_be_bytes());
        out[16..20].copy_from_slice(&h4.to_be_bytes());
        out
    }

    pub fn sha256(data: &[u8]) -> [u8; 32] {
        const K: [u32; 64] = [
            0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
            0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
            0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
            0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
            0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
            0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
            0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
            0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
            0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
            0xc67178f2,
        ];
        let mut s = [
            0x6a09e667u32,
            0xbb67ae85,
            0x3c6ef372,
            0xa54ff53a,
            0x510e527f,
            0x9b05688c,
            0x1f83d9ab,
            0x5be0cd19,
        ];
        let mut msg = data.to_vec();
        msg.push(0x80);
        while msg.len() % 64 != 56 {
            msg.push(0);
        }
        msg.extend_from_slice(&((data.len() as u64) * 8).to_be_bytes());
        for c in msg.as_chunks::<64>().0 {
            let mut w = [0u32; 64];
            for i in 0..16 {
                w[i] = u32::from_be_bytes(c[i * 4..i * 4 + 4].try_into().unwrap());
            }
            for i in 16..64 {
                let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
                let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
                w[i] = w[i - 16]
                    .wrapping_add(s0)
                    .wrapping_add(w[i - 7])
                    .wrapping_add(s1);
            }
            let [mut a, mut b, mut cc, mut d, mut e, mut f, mut g, mut h] = s;
            for i in 0..64 {
                let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
                let ch = (e & f) ^ ((!e) & g);
                let t1 = h
                    .wrapping_add(s1)
                    .wrapping_add(ch)
                    .wrapping_add(K[i])
                    .wrapping_add(w[i]);
                let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
                let maj = (a & b) ^ (a & cc) ^ (b & cc);
                let t2 = s0.wrapping_add(maj);
                h = g;
                g = f;
                f = e;
                e = d.wrapping_add(t1);
                d = cc;
                cc = b;
                b = a;
                a = t1.wrapping_add(t2);
            }
            for (idx, val) in [a, b, cc, d, e, f, g, h].into_iter().enumerate() {
                s[idx] = s[idx].wrapping_add(val);
            }
        }
        let mut out = [0u8; 32];
        for (i, w) in s.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&w.to_be_bytes());
        }
        out
    }

    pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
        let mut block = [0u8; 64];
        if key.len() > 64 {
            block[..32].copy_from_slice(&sha256(key));
        } else {
            block[..key.len()].copy_from_slice(key);
        }
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5cu8; 64];
        for i in 0..64 {
            ipad[i] ^= block[i];
            opad[i] ^= block[i];
        }
        let mut in_buf = ipad.to_vec();
        in_buf.extend_from_slice(data);
        let d = sha256(&in_buf);
        let mut out_buf = opad.to_vec();
        out_buf.extend_from_slice(&d);
        sha256(&out_buf)
    }

    pub fn pbkdf2(pw: &[u8], salt: &[u8], iters: u32) -> [u8; 32] {
        let mut init = salt.to_vec();
        init.extend_from_slice(&1u32.to_be_bytes());
        let mut u = hmac_sha256(pw, &init);
        let mut out = u;
        for _ in 1..iters {
            u = hmac_sha256(pw, &u);
            for i in 0..32 {
                out[i] ^= u[i];
            }
        }
        out
    }

    pub fn md5_hex(data: &[u8]) -> String {
        const K: [u32; 64] = [
            0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
            0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
            0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
            0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
            0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
            0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
            0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
            0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
            0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
            0xeb86d391,
        ];
        const S: [u32; 64] = [
            7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20,
            5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
            6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
        ];
        let mut msg = data.to_vec();
        msg.push(0x80);
        while msg.len() % 64 != 56 {
            msg.push(0);
        }
        msg.extend_from_slice(&((data.len() as u64) * 8).to_le_bytes());
        let (mut a0, mut b0, mut c0, mut d0) = (
            0x6745_2301u32,
            0xefcd_ab89u32,
            0x98ba_dcfeu32,
            0x1032_5476u32,
        );
        for chunk in msg.as_chunks::<64>().0 {
            let mut m = [0u32; 16];
            for i in 0..16 {
                m[i] = u32::from_le_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
            }
            let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
            for i in 0..64 {
                let (f, g) = match i {
                    0..=15 => ((b & c) | ((!b) & d), i),
                    16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                    32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                    _ => (c ^ (b | (!d)), (7 * i) % 16),
                };
                let tmp = d;
                d = c;
                c = b;
                b = b.wrapping_add(
                    a.wrapping_add(f)
                        .wrapping_add(K[i])
                        .wrapping_add(m[g])
                        .rotate_left(S[i]),
                );
                a = tmp;
            }
            a0 = a0.wrapping_add(a);
            b0 = b0.wrapping_add(b);
            c0 = c0.wrapping_add(c);
            d0 = d0.wrapping_add(d);
        }
        let mut out = String::with_capacity(32);
        for word in [a0, b0, c0, d0] {
            for b in word.to_le_bytes() {
                out.push_str(&format!("{b:02x}"));
            }
        }
        out
    }

    pub fn b64_encode(input: &[u8]) -> String {
        const TBL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for c in input.chunks(3) {
            let b0 = c[0] as u32;
            let b1 = if c.len() > 1 { c[1] as u32 } else { 0 };
            let b2 = if c.len() > 2 { c[2] as u32 } else { 0 };
            let v = (b0 << 16) | (b1 << 8) | b2;
            out.push(TBL[((v >> 18) & 63) as usize] as char);
            out.push(TBL[((v >> 12) & 63) as usize] as char);
            out.push(if c.len() > 1 {
                TBL[((v >> 6) & 63) as usize] as char
            } else {
                '='
            });
            out.push(if c.len() > 2 {
                TBL[(v & 63) as usize] as char
            } else {
                '='
            });
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Mock MySQL Wire v10 TCP Server Test (native + AuthSwitch caching_sha2_password)
// ---------------------------------------------------------------------------

fn mysql_write_pkt(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ];
    stream.write_all(&hdr).unwrap();
    stream.write_all(payload).unwrap();
    stream.flush().unwrap();
}

fn mysql_read_pkt(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).unwrap();
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).unwrap();
    (hdr[3], buf)
}

fn write_lenenc_bytes(buf: &mut Vec<u8>, data: &[u8]) {
    let len = data.len();
    if len < 251 {
        buf.push(len as u8);
    } else if len < 65536 {
        buf.push(0xfc);
        buf.extend_from_slice(&(len as u16).to_le_bytes());
    } else {
        buf.push(0xfd);
        buf.push((len & 0xff) as u8);
        buf.push(((len >> 8) & 0xff) as u8);
        buf.push(((len >> 16) & 0xff) as u8);
    }
    buf.extend_from_slice(data);
}

fn send_mysql_resultset(stream: &mut TcpStream, cols: &[&str], rows: &[Vec<Option<&[u8]>>]) {
    let mut seq = 1u8;
    mysql_write_pkt(stream, seq, &[cols.len() as u8]);
    seq += 1;
    for col in cols {
        let mut def = Vec::new();
        for s in ["def", "", "", "", *col, *col] {
            write_lenenc_bytes(&mut def, s.as_bytes());
        }
        def.extend_from_slice(&[
            0x0c, 0x2d, 0x00, 0x20, 0x00, 0x00, 0x00, 0xfd, 0x00, 0x00, 0x00, 0x00,
        ]);
        mysql_write_pkt(stream, seq, &def);
        seq += 1;
    }
    mysql_write_pkt(stream, seq, &[0xfe, 0, 0, 2, 0]);
    seq += 1;
    for r in rows {
        let mut rp = Vec::new();
        for cell in r {
            match cell {
                None => rp.push(0xfb),
                Some(b) => write_lenenc_bytes(&mut rp, b),
            }
        }
        mysql_write_pkt(stream, seq, &rp);
        seq += 1;
    }
    mysql_write_pkt(stream, seq, &[0xfe, 0, 0, 2, 0]);
}

fn handle_mock_mysql_conn(mut stream: TcpStream, switch_to_sha2: bool) {
    let seed1 = *b"12345678";
    let seed2 = *b"abcdefghijkl";
    let mut full_seed = Vec::with_capacity(20);
    full_seed.extend_from_slice(&seed1);
    full_seed.extend_from_slice(&seed2);

    // Send HandshakeV10 greeting
    let mut g = vec![0x0a];
    g.extend_from_slice(b"8.0.36-mock\0");
    g.extend_from_slice(&1u32.to_le_bytes()); // conn id
    g.extend_from_slice(&seed1);
    g.push(0); // filler
    let cap: u32 = 0x0008_8209; // LONG_PASSWORD | CONNECT_WITH_DB | PROTOCOL_41 | SECURE_CONNECTION | PLUGIN_AUTH
    g.extend_from_slice(&(cap as u16).to_le_bytes());
    g.push(45); // charset
    g.extend_from_slice(&2u16.to_le_bytes()); // status
    g.extend_from_slice(&((cap >> 16) as u16).to_le_bytes());
    g.push(21); // auth_data_len
    g.extend_from_slice(&[0u8; 10]);
    g.extend_from_slice(&seed2);
    g.push(0);
    g.extend_from_slice(b"mysql_native_password\0");
    mysql_write_pkt(&mut stream, 0, &g);

    let (seq, resp) = mysql_read_pkt(&mut stream);
    if switch_to_sha2 {
        let switch_seed = *b"01234567890123456789";
        let mut sw = vec![0xfe];
        sw.extend_from_slice(b"caching_sha2_password\0");
        sw.extend_from_slice(&switch_seed);
        sw.push(0);
        mysql_write_pkt(&mut stream, seq + 1, &sw);

        let (seq2, tok) = mysql_read_pkt(&mut stream);
        assert_eq!(tok.len(), 32);
        let s1 = mock_crypto::sha256(b"secret@1");
        let s2 = mock_crypto::sha256(&s1);
        let mut cat = s2.to_vec();
        cat.extend_from_slice(&switch_seed);
        let h = mock_crypto::sha256(&cat);
        let expected: Vec<u8> = (0..32).map(|i| s1[i] ^ h[i]).collect();
        assert_eq!(tok, expected);

        mysql_write_pkt(&mut stream, seq2 + 1, &[0x01, 0x03]); // fast auth ok
        mysql_write_pkt(&mut stream, seq2 + 2, &[0x00, 0, 0, 2, 0, 0, 0]);
    } else {
        // Parse HandshakeResponse41 header (32B) + user\0 + len(1B) + 20B token
        let user_end = resp[32..].iter().position(|&b| b == 0).unwrap();
        let auth_pos = 32 + user_end + 1;
        let auth_len = resp[auth_pos] as usize;
        assert_eq!(auth_len, 20);
        let got_tok = &resp[auth_pos + 1..auth_pos + 1 + auth_len];
        let s1 = mock_crypto::sha1(b"secret@1");
        let s2 = mock_crypto::sha1(&s1);
        let mut cat = full_seed.clone();
        cat.extend_from_slice(&s2);
        let h = mock_crypto::sha1(&cat);
        let expected: Vec<u8> = (0..20).map(|i| s1[i] ^ h[i]).collect();
        assert_eq!(got_tok, expected.as_slice());

        mysql_write_pkt(&mut stream, seq + 1, &[0x00, 0, 0, 2, 0, 0, 0]);
    }

    loop {
        let mut hdr = [0u8; 4];
        if stream.read_exact(&mut hdr).is_err() {
            break;
        }
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).unwrap();
        if buf[0] == 0x01 {
            break;
        }
        assert_eq!(buf[0], 0x03);
        let sql = std::str::from_utf8(&buf[1..]).unwrap().to_ascii_lowercase();
        if sql.contains("information_schema.tables") {
            send_mysql_resultset(
                &mut stream,
                &["table_name", "auto_increment"],
                &[
                    vec![Some(b"orders"), Some(b"11")],
                    vec![Some(b"users"), Some(b"100")],
                ],
            );
        } else if sql.contains("information_schema.columns") {
            send_mysql_resultset(
                &mut stream,
                &[
                    "table_name",
                    "column_name",
                    "column_type",
                    "is_nullable",
                    "column_default",
                    "extra",
                ],
                &[
                    vec![
                        Some(b"users"),
                        Some(b"id"),
                        Some(b"int"),
                        Some(b"NO"),
                        None,
                        Some(b"auto_increment"),
                    ],
                    vec![
                        Some(b"users"),
                        Some(b"name"),
                        Some(b"varchar(64)"),
                        Some(b"NO"),
                        None,
                        Some(b""),
                    ],
                    vec![
                        Some(b"users"),
                        Some(b"raw"),
                        Some(b"varbinary(16)"),
                        Some(b"YES"),
                        None,
                        Some(b""),
                    ],
                    vec![
                        Some(b"orders"),
                        Some(b"oid"),
                        Some(b"int"),
                        Some(b"NO"),
                        None,
                        Some(b"auto_increment"),
                    ],
                    vec![
                        Some(b"orders"),
                        Some(b"uid"),
                        Some(b"int"),
                        Some(b"NO"),
                        None,
                        Some(b""),
                    ],
                    vec![
                        Some(b"orders"),
                        Some(b"amt"),
                        Some(b"double"),
                        Some(b"NO"),
                        None,
                        Some(b""),
                    ],
                ],
            );
        } else if sql.contains("information_schema.table_constraints") {
            send_mysql_resultset(
                &mut stream,
                &[
                    "table_name",
                    "constraint_name",
                    "constraint_type",
                    "column_name",
                ],
                &[
                    vec![
                        Some(b"users"),
                        Some(b"PRIMARY"),
                        Some(b"PRIMARY KEY"),
                        Some(b"id"),
                    ],
                    vec![
                        Some(b"orders"),
                        Some(b"PRIMARY"),
                        Some(b"PRIMARY KEY"),
                        Some(b"oid"),
                    ],
                ],
            );
        } else if sql.contains("information_schema.referential_constraints") {
            send_mysql_resultset(
                &mut stream,
                &[
                    "table_name",
                    "constraint_name",
                    "column_name",
                    "referenced_table_name",
                    "referenced_column_name",
                    "delete_rule",
                ],
                &[vec![
                    Some(b"orders"),
                    Some(b"fk_u"),
                    Some(b"uid"),
                    Some(b"users"),
                    Some(b"id"),
                    Some(b"CASCADE"),
                ]],
            );
        } else if sql.contains("information_schema.statistics") {
            send_mysql_resultset(
                &mut stream,
                &[
                    "table_name",
                    "index_name",
                    "non_unique",
                    "column_name",
                    "index_type",
                ],
                &[vec![
                    Some(b"orders"),
                    Some(b"idx_uid"),
                    Some(b"1"),
                    Some(b"uid"),
                    Some(b"BTREE"),
                ]],
            );
        } else if sql.contains("information_schema.views") {
            send_mysql_resultset(
                &mut stream,
                &["table_name", "view_definition"],
                &[vec![
                    Some(b"v_o"),
                    Some(b"select oid, amt from `shop`.`orders`"),
                ]],
            );
        } else if sql.contains("count(*)") {
            let cnt = if sql.contains("where") {
                b"1".as_slice()
            } else {
                b"2".as_slice()
            };
            send_mysql_resultset(&mut stream, &["c"], &[vec![Some(cnt)]]);
        } else if sql.contains("`users`") {
            send_mysql_resultset(
                &mut stream,
                &["id", "name", "raw"],
                &[
                    vec![Some(b"1"), Some(b"Alice"), Some(b"\x00\x80\xff\x01")],
                    vec![Some(b"2"), Some(b"Bob"), None],
                ],
            );
        } else if sql.contains("`orders`") {
            if sql.contains("where") {
                send_mysql_resultset(
                    &mut stream,
                    &["oid", "uid", "amt"],
                    &[vec![Some(b"10"), Some(b"1"), Some(b"99.5")]],
                );
            } else {
                send_mysql_resultset(
                    &mut stream,
                    &["oid", "uid", "amt"],
                    &[
                        vec![Some(b"9"), Some(b"1"), Some(b"5.0")],
                        vec![Some(b"10"), Some(b"1"), Some(b"99.5")],
                    ],
                );
            }
        }
    }
}

#[test]
fn online_mysql_wire_v10_end_to_end() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = thread::spawn(move || {
        // Conn 1: dry-run via mysql_native_password
        let (s1, _) = listener.accept().unwrap();
        handle_mock_mysql_conn(s1, false);
        // Conn 2: real migrate via AuthSwitch -> caching_sha2_password
        let (s2, _) = listener.accept().unwrap();
        handle_mock_mysql_conn(s2, true);
    });

    let url = format!("mysql://migrator:secret%401@127.0.0.1:{port}/shop");
    let dry = Database::assess_source(
        &url,
        MigrationSource::Auto,
        &MigrationOptions::new().dry_run(true),
    )
    .unwrap();
    assert_eq!(dry.tables, vec![("users".into(), 2), ("orders".into(), 2)]);
    assert!(dry.sequences.contains(&("users".into(), 99)));

    let mut db = Database::open_in_memory().unwrap();
    let rep = db
        .migrate_source(
            &url,
            MigrationSource::Auto,
            &MigrationOptions::new()
                .verify(true)
                .where_clause("oid >= 10"),
        )
        .unwrap();
    assert!(rep.verified.iter().all(|v| v.matched));
    assert_eq!(rep.indexes, vec!["idx_uid".to_string()]);
    assert_eq!(rep.views, vec!["v_o".to_string()]);

    let urows = db
        .execute("SELECT id, name, raw FROM users ORDER BY id", &[])
        .unwrap()
        .rows;
    assert_eq!(
        urows[0],
        vec![
            Value::Integer(1),
            Value::Text("Alice".into()),
            Value::Blob(vec![0x00, 0x80, 0xff, 0x01]),
        ]
    );
    let next_u = db
        .execute("INSERT INTO users(name) VALUES ('New') RETURNING id", &[])
        .unwrap()
        .rows;
    assert_eq!(next_u, vec![vec![Value::Integer(100)]]);
    db.close().unwrap();
    srv.join().unwrap();
}

// ---------------------------------------------------------------------------
// Mock PGWire v3.0 TCP Server Test (MD5 + SCRAM-SHA-256 mutual auth)
// ---------------------------------------------------------------------------

fn pg_send_msg(stream: &mut TcpStream, tag: u8, body: &[u8]) {
    let total = (4 + body.len()) as i32;
    stream.write_all(&[tag]).unwrap();
    stream.write_all(&total.to_be_bytes()).unwrap();
    stream.write_all(body).unwrap();
    stream.flush().unwrap();
}

fn pg_read_startup(stream: &mut TcpStream) -> Vec<(String, String)> {
    let mut hdr = [0u8; 8];
    stream.read_exact(&mut hdr).unwrap();
    let total = u32::from_be_bytes(hdr[0..4].try_into().unwrap()) as usize;
    let mut body = vec![0u8; total - 8];
    stream.read_exact(&mut body).unwrap();
    let parts: Vec<&[u8]> = body.split(|&b| b == 0).filter(|s| !s.is_empty()).collect();
    let mut out = Vec::new();
    for pair in parts.as_chunks::<2>().0 {
        out.push((
            String::from_utf8_lossy(pair[0]).into_owned(),
            String::from_utf8_lossy(pair[1]).into_owned(),
        ));
    }
    out
}

fn pg_read_frontend(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    if stream.read_exact(&mut hdr).is_err() {
        return None;
    }
    let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
    let mut body = vec![0u8; len - 4];
    if len > 4 {
        stream.read_exact(&mut body).unwrap();
    }
    Some((hdr[0], body))
}

fn pg_send_rows(stream: &mut TcpStream, cols: &[&str], rows: &[Vec<Option<&[u8]>>]) {
    let mut td = (cols.len() as u16).to_be_bytes().to_vec();
    for c in cols {
        td.extend_from_slice(c.as_bytes());
        td.push(0);
        td.extend_from_slice(&[0u8; 18]);
    }
    pg_send_msg(stream, b'T', &td);
    for r in rows {
        let mut dr = (cols.len() as u16).to_be_bytes().to_vec();
        for cell in r {
            match cell {
                None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(b) => {
                    dr.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    dr.extend_from_slice(b);
                }
            }
        }
        pg_send_msg(stream, b'D', &dr);
    }
    let tag = format!("SELECT {}\0", rows.len());
    pg_send_msg(stream, b'C', tag.as_bytes());
    pg_send_msg(stream, b'Z', b"I");
}

fn handle_mock_pg_conn(mut stream: TcpStream, use_scram: bool) {
    let params = pg_read_startup(&mut stream);
    let user = params
        .iter()
        .find(|(k, _)| k == "user")
        .map(|(_, v)| v.as_str())
        .unwrap_or("postgres");
    let pw = "pgpass";

    if use_scram {
        pg_send_msg(
            &mut stream,
            b'R',
            &[
                0, 0, 0, 10, b'S', b'C', b'R', b'A', b'M', b'-', b'S', b'H', b'A', b'-', b'2',
                b'5', b'6', 0, 0,
            ],
        );
        let (tag, body) = pg_read_frontend(&mut stream).unwrap();
        assert_eq!(tag, b'p');
        let nul = body.iter().position(|&b| b == 0).unwrap();
        let initial_len = i32::from_be_bytes(body[nul + 1..nul + 5].try_into().unwrap()) as usize;
        let client_first = std::str::from_utf8(&body[nul + 5..nul + 5 + initial_len]).unwrap();
        let bare = client_first.strip_prefix("n,,").unwrap();
        let client_nonce = bare.split("r=").nth(1).unwrap();

        let full_nonce = format!("{client_nonce}srvnonce");
        let salt = b"saltsaltsalt";
        let iters = 4096u32;
        let server_first = format!(
            "r={full_nonce},s={},i={iters}",
            mock_crypto::b64_encode(salt)
        );
        let mut sfirst_pkt = 11i32.to_be_bytes().to_vec();
        sfirst_pkt.extend_from_slice(server_first.as_bytes());
        pg_send_msg(&mut stream, b'R', &sfirst_pkt);

        let (tag2, body2) = pg_read_frontend(&mut stream).unwrap();
        assert_eq!(tag2, b'p');
        let cfinal = std::str::from_utf8(&body2).unwrap();
        let no_proof = cfinal.split(",p=").next().unwrap();
        let auth_msg = format!("{bare},{server_first},{no_proof}");
        let salted = mock_crypto::pbkdf2(pw.as_bytes(), salt, iters);
        let srv_key = mock_crypto::hmac_sha256(&salted, b"Server Key");
        let srv_sig = mock_crypto::hmac_sha256(&srv_key, auth_msg.as_bytes());
        let sfinal = format!("v={}", mock_crypto::b64_encode(&srv_sig));
        let mut sfinal_pkt = 12i32.to_be_bytes().to_vec();
        sfinal_pkt.extend_from_slice(sfinal.as_bytes());
        pg_send_msg(&mut stream, b'R', &sfinal_pkt);
        pg_send_msg(&mut stream, b'R', &0i32.to_be_bytes());
    } else {
        let salt = [0x11, 0x22, 0x33, 0x44];
        let mut challenge = 5i32.to_be_bytes().to_vec();
        challenge.extend_from_slice(&salt);
        pg_send_msg(&mut stream, b'R', &challenge);

        let (tag, body) = pg_read_frontend(&mut stream).unwrap();
        assert_eq!(tag, b'p');
        let got = std::str::from_utf8(&body).unwrap().trim_end_matches('\0');
        let mut inner = pw.as_bytes().to_vec();
        inner.extend_from_slice(user.as_bytes());
        let inner_hex = mock_crypto::md5_hex(&inner);
        let mut outer = inner_hex.into_bytes();
        outer.extend_from_slice(&salt);
        assert_eq!(got, format!("md5{}", mock_crypto::md5_hex(&outer)));
        pg_send_msg(&mut stream, b'R', &0i32.to_be_bytes());
    }

    pg_send_msg(&mut stream, b'S', b"server_version\x0016.2\x00");
    pg_send_msg(&mut stream, b'Z', b"I");

    while let Some((tag, body)) = pg_read_frontend(&mut stream) {
        if tag == b'X' {
            break;
        }
        assert_eq!(tag, b'Q');
        let sql = std::str::from_utf8(&body)
            .unwrap()
            .trim_end_matches('\0')
            .to_ascii_lowercase();
        if sql.contains("information_schema.tables") {
            pg_send_rows(
                &mut stream,
                &["table_name"],
                &[vec![Some(b"items")], vec![Some(b"groups")]],
            );
        } else if sql.contains("information_schema.columns") {
            pg_send_rows(
                &mut stream,
                &[
                    "table_name",
                    "column_name",
                    "data_type",
                    "udt_name",
                    "is_nullable",
                    "column_default",
                    "is_identity",
                ],
                &[
                    vec![
                        Some(b"groups"),
                        Some(b"gid"),
                        Some(b"integer"),
                        Some(b"int4"),
                        Some(b"NO"),
                        Some(b"nextval('groups_gid_seq'::regclass)"),
                        Some(b"NO"),
                    ],
                    vec![
                        Some(b"groups"),
                        Some(b"title"),
                        Some(b"text"),
                        Some(b"text"),
                        Some(b"NO"),
                        None,
                        Some(b"NO"),
                    ],
                    vec![
                        Some(b"items"),
                        Some(b"id"),
                        Some(b"integer"),
                        Some(b"int4"),
                        Some(b"NO"),
                        None,
                        Some(b"YES"),
                    ],
                    vec![
                        Some(b"items"),
                        Some(b"gid"),
                        Some(b"integer"),
                        Some(b"int4"),
                        Some(b"NO"),
                        None,
                        Some(b"NO"),
                    ],
                    vec![
                        Some(b"items"),
                        Some(b"ok"),
                        Some(b"boolean"),
                        Some(b"bool"),
                        Some(b"NO"),
                        Some(b"true"),
                        Some(b"NO"),
                    ],
                    vec![
                        Some(b"items"),
                        Some(b"blob"),
                        Some(b"bytea"),
                        Some(b"bytea"),
                        Some(b"YES"),
                        None,
                        Some(b"NO"),
                    ],
                ],
            );
        } else if sql.contains("last_value") {
            pg_send_rows(
                &mut stream,
                &["last_value", "is_called"],
                &[vec![Some(b"77"), Some(b"t")]],
            );
        } else if sql.contains("constraint_type in ('primary key'") {
            pg_send_rows(
                &mut stream,
                &[
                    "table_name",
                    "constraint_name",
                    "constraint_type",
                    "column_name",
                ],
                &[
                    vec![
                        Some(b"groups"),
                        Some(b"groups_pkey"),
                        Some(b"PRIMARY KEY"),
                        Some(b"gid"),
                    ],
                    vec![
                        Some(b"items"),
                        Some(b"items_pkey"),
                        Some(b"PRIMARY KEY"),
                        Some(b"id"),
                    ],
                ],
            );
        } else if sql.contains("constraint_type = 'foreign key'") {
            pg_send_rows(
                &mut stream,
                &[
                    "table_name",
                    "constraint_name",
                    "column_name",
                    "table_name",
                    "column_name",
                    "delete_rule",
                ],
                &[vec![
                    Some(b"items"),
                    Some(b"fk_g"),
                    Some(b"gid"),
                    Some(b"groups"),
                    Some(b"gid"),
                    Some(b"CASCADE"),
                ]],
            );
        } else if sql.contains("pg_indexes") {
            pg_send_rows(
                &mut stream,
                &["tablename", "indexname", "indexdef"],
                &[vec![
                    Some(b"items"),
                    Some(b"idx_items_gid"),
                    Some(b"CREATE INDEX idx_items_gid ON public.items USING btree (gid)"),
                ]],
            );
        } else if sql.contains("information_schema.views") {
            pg_send_rows(
                &mut stream,
                &["table_name", "view_definition"],
                &[vec![Some(b"v_items"), Some(b"SELECT id, gid FROM items")]],
            );
        } else if sql.contains("count(*)") {
            pg_send_rows(&mut stream, &["c"], &[vec![Some(b"2")]]);
        } else if sql.contains("\"groups\"") {
            pg_send_rows(
                &mut stream,
                &["gid", "title"],
                &[vec![Some(b"1"), Some(b"Core")]],
            );
        } else if sql.contains("\"items\"") {
            if sql.contains("where") {
                pg_send_rows(
                    &mut stream,
                    &["id", "gid", "ok", "blob"],
                    &[vec![Some(b"2"), Some(b"1"), Some(b"t"), Some(b"\\xcafe")]],
                );
            } else {
                pg_send_rows(
                    &mut stream,
                    &["id", "gid", "ok", "blob"],
                    &[
                        vec![Some(b"1"), Some(b"1"), Some(b"f"), None],
                        vec![Some(b"2"), Some(b"1"), Some(b"t"), Some(b"\\xcafe")],
                    ],
                );
            }
        }
    }
}

#[test]
fn online_postgres_wire_v3_end_to_end() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = thread::spawn(move || {
        // Conn 1: dry-run via MD5
        let (s1, _) = listener.accept().unwrap();
        handle_mock_pg_conn(s1, false);
        // Conn 2: migrate via SCRAM-SHA-256 mutual auth
        let (s2, _) = listener.accept().unwrap();
        handle_mock_pg_conn(s2, true);
    });

    let url = format!("postgres://pguser:pgpass@127.0.0.1:{port}/app");
    let dry = Database::assess_source(
        &url,
        MigrationSource::Auto,
        &MigrationOptions::new().dry_run(true),
    )
    .unwrap();
    assert_eq!(dry.tables, vec![("groups".into(), 2), ("items".into(), 2)]);
    assert!(dry.sequences.contains(&("groups".into(), 77)));

    let mut db = Database::open_in_memory().unwrap();
    let rep = db
        .migrate_source(
            &url,
            MigrationSource::Postgres,
            &MigrationOptions::new().verify(true).where_clause("id >= 2"),
        )
        .unwrap();
    assert!(rep.verified.iter().all(|v| v.matched));
    assert_eq!(rep.indexes, vec!["idx_items_gid".to_string()]);
    assert_eq!(rep.views, vec!["v_items".to_string()]);

    let rows = db
        .execute("SELECT id, gid, ok, blob FROM items", &[])
        .unwrap()
        .rows;
    assert_eq!(
        rows,
        vec![vec![
            Value::Integer(2),
            Value::Integer(1),
            Value::Boolean(true),
            Value::Blob(vec![0xca, 0xfe]),
        ]]
    );
    let next_g = db
        .execute(
            "INSERT INTO groups(title) VALUES ('Next') RETURNING gid",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(next_g, vec![vec![Value::Integer(78)]]);
    db.close().unwrap();
    srv.join().unwrap();
}
