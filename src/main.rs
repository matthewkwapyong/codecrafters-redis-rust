use anyhow::Result;
use bytes::{Buf, Bytes, BytesMut};
use dashmap::DashMap;
use resp::{Value, encode};
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self, UnboundedSender};
use tokio::sync::{Mutex, Notify};
use tokio::time::{sleep, timeout};

mod command;
mod rdb;
use command::{Command, Command::*};
pub struct StreamEntry {
    pub id: (u64, u64), // (milliseconds, sequence)
    pub fields: Vec<(Bytes, Bytes)>,
}

static STORE: LazyLock<DashMap<Bytes, Bytes>> = LazyLock::new(DashMap::new);
static LIST: LazyLock<DashMap<Bytes, Vec<Bytes>>> = LazyLock::new(DashMap::new);
static NOTIFY: LazyLock<DashMap<Bytes, Arc<Notify>>> = LazyLock::new(DashMap::new);
static STREAM: LazyLock<DashMap<Bytes, Vec<StreamEntry>>> = LazyLock::new(DashMap::new);
static STREAM_NOTIFY: LazyLock<DashMap<Bytes, Arc<Notify>>> = LazyLock::new(DashMap::new);
static KEY_VERSIONS: LazyLock<DashMap<Bytes, u64>> = LazyLock::new(DashMap::new);
static IS_SLAVE: OnceLock<bool> = OnceLock::new();

static RDB_DIR: OnceLock<String> = OnceLock::new();
static RDB_FILENAME: OnceLock<String> = OnceLock::new();

static APPENDONLY: OnceLock<String> = OnceLock::new();
static APPENDDIRNAME: OnceLock<String> = OnceLock::new();
static APPENDFILENAME: OnceLock<String> = OnceLock::new();
static APPENDFSYNC: OnceLock<String> = OnceLock::new();
static AOF_FILE: OnceLock<Mutex<std::fs::File>> = OnceLock::new();

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);
static CHANNELS: LazyLock<DashMap<String, HashMap<u64, UnboundedSender<Vec<u8>>>>> =
    LazyLock::new(DashMap::new);
struct Replica {
    writer: OwnedWriteHalf,
    ack_offset: Arc<AtomicUsize>,
}
struct User {
    nopass: bool,
    passwords: Vec<String>,
}

static USERS: LazyLock<DashMap<String, User>> = LazyLock::new(|| {
    let users = DashMap::new();
    users.insert(
        "default".to_string(),
        User {
            nopass: true,
            passwords: Vec::new(),
        },
    );
    users
});

static REPLICAS: LazyLock<Mutex<Vec<Replica>>> = LazyLock::new(|| Mutex::new(Vec::new()));
static MASTER_OFFSET: AtomicUsize = AtomicUsize::new(0);
static ACK_NOTIFY: LazyLock<Notify> = LazyLock::new(Notify::new);

const MASTER_REPLID: &str = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
const EMPTY_RDB: &[u8] = &[
    0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfa, 0x09, 0x72, 0x65, 0x64, 0x69, 0x73,
    0x2d, 0x76, 0x65, 0x72, 0x05, 0x37, 0x2e, 0x32, 0x2e, 0x30, 0xfa, 0x0a, 0x72, 0x65, 0x64, 0x69,
    0x73, 0x2d, 0x62, 0x69, 0x74, 0x73, 0xc0, 0x40, 0xfa, 0x05, 0x63, 0x74, 0x69, 0x6d, 0x65, 0xc2,
    0x6d, 0x08, 0xbc, 0x65, 0xfa, 0x08, 0x75, 0x73, 0x65, 0x64, 0x2d, 0x6d, 0x65, 0x6d, 0xc2, 0xb0,
    0xc4, 0x10, 0x00, 0xfa, 0x08, 0x61, 0x6f, 0x66, 0x2d, 0x62, 0x61, 0x73, 0x65, 0xc0, 0x00, 0xff,
    0xf0, 0x6e, 0x3b, 0xfe, 0xc0, 0xff, 0x5a, 0xa2,
];

fn sha256_hex(input: &[u8]) -> String {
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

    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (input.len() as u64) * 8;
    let mut data = input.to_vec();
    data.push(0x80);
    while data.len() % 64 != 56 {
        data.push(0);
    }
    data.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in data.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    h.iter().map(|word| format!("{:08x}", word)).collect()
}

fn bump_version(key: &Bytes) {
    *KEY_VERSIONS.entry(key.clone()).or_insert(0) += 1;
}

fn is_write_command(cmd: &Command) -> bool {
    matches!(
        cmd,
        SET { .. } | RPUSH(..) | LPUSH(..) | LPOP(..) | BLPOP { .. } | XADD { .. } | INCR(..)
    )
}
async fn propagate(bytes: &[u8]) {
    let mut replicas = REPLICAS.lock().await;
    if replicas.is_empty() {
        return;
    }

    MASTER_OFFSET.fetch_add(bytes.len(), Ordering::SeqCst);

    let mut alive = Vec::with_capacity(replicas.len());
    for mut replica in replicas.drain(..) {
        if replica.writer.write_all(bytes).await.is_ok() {
            alive.push(replica);
        }
    }
    *replicas = alive;
}
fn parse_incr_aof_from_manifest(content: &str) -> Option<String> {
    let mut active = None;
    for line in content.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        // Format: file <name> seq <num> type i
        if parts.len() >= 6 && parts[0] == "file" && parts[4] == "type" && parts[5] == "i" {
            active = Some(parts[1].to_string());
        }
    }
    active
}
async fn append_to_aof(bytes: &[u8]) {
    let Some(file_mutex) = AOF_FILE.get() else {
        return;
    };

    let mut file = file_mutex.lock().await;
    if file.write_all(bytes).is_ok() {
        let fsync_always = APPENDFSYNC
            .get()
            .map(|v| v.eq_ignore_ascii_case("always"))
            .unwrap_or(false);

        if fsync_always {
            let _ = file.sync_all();
        }
    }
}
/// Decodes one RESP array of bulk strings from `buf`, returning (Value, bytes_consumed).
/// Returns `None` if `buf` doesn't contain a complete frame yet.
fn decode_resp_command(buf: &[u8]) -> Option<(Value, usize)> {
    if buf.first() != Some(&b'*') {
        return None;
    }

    let first_crlf = buf.windows(2).position(|w| w == b"\r\n")?;
    let count: usize = std::str::from_utf8(&buf[1..first_crlf])
        .ok()?
        .parse()
        .ok()?;
    let mut pos = first_crlf + 2;

    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        if buf.get(pos) != Some(&b'$') {
            return None;
        }
        let crlf = buf[pos..].windows(2).position(|w| w == b"\r\n")?;
        let len: usize = std::str::from_utf8(&buf[pos + 1..pos + crlf])
            .ok()?
            .parse()
            .ok()?;
        pos += crlf + 2;

        if buf.len() < pos + len + 2 {
            return None; // incomplete bulk string
        }
        let slice = &buf[pos..pos + len];
        let val = match std::str::from_utf8(slice) {
            Ok(s) => Value::Bulk(s.to_string()),
            Err(_) => Value::BufBulk(slice.to_vec()),
        };
        items.push(val);
        pos += len + 2; // skip payload + \r\n
    }

    Some((Value::Array(items), pos))
}

async fn replay_aof(aof_path: &Path) -> Result<()> {
    let Ok(data) = std::fs::read(aof_path) else {
        return Ok(());
    };

    let mut pos = 0;
    while pos < data.len() {
        let Some((val, consumed)) = decode_resp_command(&data[pos..]) else {
            break;
        };
        pos += consumed;

        match Command::extract_command(val) {
            Ok(cmd) => {
                let _ = execute_command(cmd).await;
            }
            Err(e) => {
                eprintln!("AOF replay extract_command error: {:?}", e);
            }
        }
    }

    Ok(())
}
fn extract_command_name(val: &Value) -> Option<String> {
    let Value::Array(items) = val else {
        return None;
    };
    match items.first()? {
        Value::Bulk(s) | Value::String(s) => Some(s.to_ascii_lowercase()),
        Value::BufBulk(b) => std::str::from_utf8(b).ok().map(|s| s.to_ascii_lowercase()),
        _ => None,
    }
}
#[tokio::main]
async fn main() -> Result<()> {
    println!("Logs from your program will appear here!");
    let args: Vec<String> = std::env::args().collect();
    let mut port: u16 = 6379;
    let mut replicaof: Option<(String, u16)> = None;
    let mut dir = std::env::current_dir()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mut dbfilename = String::new();
    let mut appendonly = "no".to_string();
    let mut appenddirname = "appendonlydir".to_string();
    let mut appendfilename = "appendonly.aof".to_string();
    let mut appendfsync = "everysec".to_string();

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--port" => {
                if let Some(p) = args.get(i + 1) {
                    port = p.parse::<u16>()?;
                    i += 1;
                }
            }
            "--replicaof" => {
                if let Some(val) = args.get(i + 1) {
                    let parts: Vec<&str> = val.split_whitespace().collect();
                    if parts.len() == 2 {
                        let master_host = parts[0].to_string();
                        let master_port = parts[1].parse::<u16>()?;
                        replicaof = Some((master_host, master_port));
                    }
                    i += 1;
                }
            }
            "--dir" => {
                if let Some(d) = args.get(i + 1) {
                    dir = d.clone();
                    i += 1;
                }
            }
            "--dbfilename" => {
                if let Some(f) = args.get(i + 1) {
                    dbfilename = f.clone();
                    i += 1;
                }
            }
            "--appendonly" => {
                if let Some(v) = args.get(i + 1) {
                    appendonly = v.clone();
                    i += 1;
                }
            }
            "--appenddirname" => {
                if let Some(v) = args.get(i + 1) {
                    appenddirname = v.clone();
                    i += 1;
                }
            }
            "--appendfilename" => {
                if let Some(v) = args.get(i + 1) {
                    appendfilename = v.clone();
                    i += 1;
                }
            }
            "--appendfsync" => {
                if let Some(v) = args.get(i + 1) {
                    appendfsync = v.clone();
                    i += 1;
                }
            }
            _ => {}
        }
        i += 1;
    }

    let _ = IS_SLAVE.set(replicaof.is_some());
    let _ = RDB_DIR.set(dir.clone());
    let _ = RDB_FILENAME.set(dbfilename.clone());
    let _ = APPENDONLY.set(appendonly.clone());
    let _ = APPENDDIRNAME.set(appenddirname.clone());
    let _ = APPENDFILENAME.set(appendfilename.clone());
    let _ = APPENDFSYNC.set(appendfsync);

    if appendonly.eq_ignore_ascii_case("yes") {
        let aof_dir = Path::new(&dir).join(&appenddirname);
        std::fs::create_dir_all(&aof_dir)?;

        let manifest_path = aof_dir.join(format!("{}.manifest", appendfilename));
        let aof_filename = if manifest_path.exists() {
            let content = std::fs::read_to_string(&manifest_path)?;
            parse_incr_aof_from_manifest(&content)
                .unwrap_or_else(|| format!("{}.1.incr.aof", appendfilename))
        } else {
            let default_name = format!("{}.1.incr.aof", appendfilename);
            let manifest_line = format!("file {} seq 1 type i\n", default_name);
            std::fs::write(&manifest_path, manifest_line)?;
            default_name
        };

        let aof_path = aof_dir.join(&aof_filename);

        if aof_path.exists() {
            replay_aof(&aof_path).await?;
        }

        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&aof_path)?;

        let _ = AOF_FILE.set(Mutex::new(file));
    }

    rdb::load_rdb(&dir, &dbfilename, &STORE);

    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), port)).await?;

    if let Some((master_host, master_port)) = replicaof {
        tokio::spawn(async move {
            if let Err(e) = connect_to_master(&master_host, master_port, port).await {
                eprintln!("Error connecting to master: {}", e);
            }
        });
    }

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("Accepted connection from {:?}", addr);
        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket).await {
                eprintln!("Error processing connection: {}", e);
            }
        });
    }
}

async fn connect_to_master(master_host: &str, master_port: u16, listening_port: u16) -> Result<()> {
    let mut master = TcpStream::connect(format!("{}:{}", master_host, master_port)).await?;
    let mut buf = BytesMut::with_capacity(4096);

    // Step 1/3: Send PING and wait for +PONG\r\n
    let ping = Value::Array(vec![Value::BufBulk(b"PING".to_vec())]);
    master.write_all(&encode(&ping)).await?;
    read_line(&mut master, &mut buf).await?;

    // Step 2/3a: Send REPLCONF listening-port <PORT> and wait for +OK\r\n
    let replconf_port = Value::Array(vec![
        Value::BufBulk(b"REPLCONF".to_vec()),
        Value::BufBulk(b"listening-port".to_vec()),
        Value::BufBulk(listening_port.to_string().into_bytes()),
    ]);
    master.write_all(&encode(&replconf_port)).await?;
    read_line(&mut master, &mut buf).await?;

    // Step 2/3b: Send REPLCONF capa psync2 and wait for +OK\r\n
    let replconf_capa = Value::Array(vec![
        Value::BufBulk(b"REPLCONF".to_vec()),
        Value::BufBulk(b"capa".to_vec()),
        Value::BufBulk(b"psync2".to_vec()),
    ]);
    master.write_all(&encode(&replconf_capa)).await?;
    read_line(&mut master, &mut buf).await?;

    // Step 3/3: Send PSYNC ? -1
    let psync = Value::Array(vec![
        Value::BufBulk(b"PSYNC".to_vec()),
        Value::BufBulk(b"?".to_vec()),
        Value::BufBulk(b"-1".to_vec()),
    ]);
    master.write_all(&encode(&psync)).await?;

    // Read +FULLRESYNC <REPL_ID> 0\r\n
    read_line(&mut master, &mut buf).await?;

    // Read RDB header: $<len>\r\n
    let rdb_header = read_line(&mut master, &mut buf).await?;
    let rdb_len: usize = std::str::from_utf8(&rdb_header[1..])?.trim().parse()?;

    // Read exactly `rdb_len` bytes of RDB binary data (no trailing \r\n)
    while buf.len() < rdb_len {
        if master.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }
    }
    buf.advance(rdb_len);

    // Process propagated commands (any leftover bytes in `buf` are handled first!)
    let mut offset: usize = 0;
    loop {
        while let Some((val, consumed)) = decode_resp_command(&buf) {
            buf.advance(consumed);

            if is_replconf_getack(&val) {
                let ack = Value::Array(vec![
                    Value::BufBulk(b"REPLCONF".to_vec()),
                    Value::BufBulk(b"ACK".to_vec()),
                    Value::BufBulk(offset.to_string().into_bytes()),
                ]);
                master.write_all(&encode(&ack)).await?;
            } else {
                match Command::extract_command(val) {
                    Ok(cmd) => {
                        let _ = execute_command(cmd).await;
                    }
                    Err(e) => {
                        eprintln!("replica extract_command error: {:?}", e);
                    }
                }
            }

            offset += consumed;
        }

        if master.read_buf(&mut buf).await? == 0 {
            break;
        }
    }
    Ok(())
}

fn is_replconf_getack(val: &Value) -> bool {
    let Value::Array(items) = val else {
        return false;
    };
    if items.len() < 2 {
        return false;
    }
    let matches_arg = |v: &Value, expected: &str| match v {
        Value::Bulk(s) | Value::String(s) => s.eq_ignore_ascii_case(expected),
        Value::BufBulk(b) => std::str::from_utf8(b)
            .map(|s| s.eq_ignore_ascii_case(expected))
            .unwrap_or(false),
        _ => false,
    };
    matches_arg(&items[0], "REPLCONF") && matches_arg(&items[1], "GETACK")
}
async fn read_line(stream: &mut TcpStream, buf: &mut BytesMut) -> Result<Vec<u8>> {
    loop {
        if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
            let line = buf.split_to(pos).to_vec();
            buf.advance(2); // skip \r\n
            return Ok(line);
        }
        if stream.read_buf(buf).await? == 0 {
            anyhow::bail!("unexpected EOF from master");
        }
    }
}

async fn handle_connection(mut stream: TcpStream) -> Result<()> {
    println!("accepted new connection");
    let client_id = NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let mut subscribed_channels: HashSet<String> = HashSet::new();
    let mut buf = BytesMut::with_capacity(4096);
    let mut in_multi = false;
    let mut queue: Vec<Command> = Vec::new();
    let mut watched_keys: Vec<(Bytes, u64)> = Vec::new();
    let mut authenticated_user: Option<String> = USERS
        .get("default")
        .filter(|user| user.nopass)
        .map(|_| "default".to_string());

    loop {
        tokio::select! {
            res = stream.read_buf(&mut buf) => {
                if res? == 0 {
                    break; // client closed connection
                }
            }
            Some(msg) = rx.recv() => {
                stream.write_all(&msg).await?;
                continue;
            }
        }
        // Decode all complete commands currently in `buf`
        while let Some((val, consumed)) = decode_resp_command(&buf) {
            let raw_cmd = buf.split_to(consumed);

            if authenticated_user.is_none() {
                let is_auth_cmd = matches!(extract_command_name(&val).as_deref(), Some("auth"));
                if !is_auth_cmd {
                    let err = Value::Error("NOAUTH Authentication required.".to_string());
                    stream.write_all(&encode(&err)).await?;
                    continue;
                }
            }

            if !subscribed_channels.is_empty() {
                if let Some(cmd_name) = extract_command_name(&val) {
                    let allowed = matches!(
                        cmd_name.as_str(),
                        "subscribe"
                            | "unsubscribe"
                            | "psubscribe"
                            | "punsubscribe"
                            | "ping"
                            | "quit"
                            | "reset"
                    );
                    if !allowed {
                        let err = Value::Error(format!(
                            "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
                            cmd_name
                        ));
                        stream.write_all(&encode(&err)).await?;
                        continue;
                    }
                }
            }

            let resp = match Command::extract_command(val) {
                Ok(command) => match command {
                    PING if !subscribed_channels.is_empty() => Value::Array(vec![
                        Value::BufBulk(b"pong".to_vec()),
                        Value::BufBulk(Vec::new()),
                    ]),
                    MULTI => {
                        in_multi = true;
                        queue.clear();
                        Value::String("OK".to_string())
                    }
                    EXEC => {
                        if !in_multi {
                            Value::Error("ERR EXEC without MULTI".to_string())
                        } else {
                            in_multi = false;

                            let dirty = watched_keys.iter().any(|(key, saved_ver)| {
                                let current_ver = KEY_VERSIONS.get(key).map(|v| *v).unwrap_or(0);
                                current_ver != *saved_ver
                            });
                            watched_keys.clear();

                            if dirty {
                                queue.clear();
                                Value::NullArray
                            } else {
                                let mut responses = Vec::with_capacity(queue.len());
                                for queued_cmd in queue.drain(..) {
                                    responses.push(execute_command(queued_cmd).await);
                                }
                                Value::Array(responses)
                            }
                        }
                    }
                    DISCARD => {
                        if !in_multi {
                            Value::Error("ERR DISCARD without MULTI".to_string())
                        } else {
                            in_multi = false;
                            queue.clear();
                            watched_keys.clear();
                            Value::String("OK".to_string())
                        }
                    }
                    WATCH(keys) => {
                        if in_multi {
                            Value::Error("ERR WATCH inside MULTI is not allowed".to_string())
                        } else {
                            for key in keys {
                                let ver = KEY_VERSIONS.get(&key).map(|v| *v).unwrap_or(0);
                                watched_keys.push((key, ver));
                            }
                            Value::String("OK".to_string())
                        }
                    }
                    UNWATCH => {
                        watched_keys.clear();
                        Value::String("OK".to_string())
                    }
                    PSYNC => {
                        let resp = Value::String(format!("FULLRESYNC {} 0", MASTER_REPLID));
                        stream.write_all(&encode(&resp)).await?;

                        let header = format!("${}\r\n", EMPTY_RDB.len());
                        stream.write_all(header.as_bytes()).await?;
                        stream.write_all(EMPTY_RDB).await?;

                        let (mut reader, writer) = stream.into_split();
                        let ack_offset = Arc::new(AtomicUsize::new(0));
                        let ack_clone = ack_offset.clone();

                        REPLICAS.lock().await.push(Replica { writer, ack_offset });

                        tokio::spawn(async move {
                            let mut buf = BytesMut::with_capacity(1024);
                            loop {
                                match reader.read_buf(&mut buf).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => {
                                        while let Some((val, consumed)) = decode_resp_command(&buf)
                                        {
                                            buf.advance(consumed);
                                            if let Some(offset) = parse_replconf_ack(&val) {
                                                ack_clone.store(offset, Ordering::SeqCst);
                                                ACK_NOTIFY.notify_waiters();
                                            }
                                        }
                                    }
                                }
                            }
                        });

                        return Ok(());
                    }
                    SUBSCRIBE(channel) => {
                        subscribed_channels.insert(channel.clone());
                        CHANNELS
                            .entry(channel.clone())
                            .or_default()
                            .insert(client_id, tx.clone());
                        Value::Array(vec![
                            Value::BufBulk(b"subscribe".to_vec()),
                            Value::BufBulk(channel.into_bytes()),
                            Value::Integer(subscribed_channels.len() as i64),
                        ])
                    }
                    UNSUBSCRIBE(channels) => {
                        let targets = if channels.is_empty() {
                            subscribed_channels.iter().cloned().collect::<Vec<_>>()
                        } else {
                            channels
                        };

                        for channel in targets {
                            subscribed_channels.remove(&channel);
                            if let Some(mut subs) = CHANNELS.get_mut(&channel) {
                                subs.remove(&client_id);
                            }
                            let msg = Value::Array(vec![
                                Value::BufBulk(b"unsubscribe".to_vec()),
                                Value::BufBulk(channel.into_bytes()),
                                Value::Integer(subscribed_channels.len() as i64),
                            ]);
                            stream.write_all(&encode(&msg)).await?;
                        }
                        continue;
                    }
                    AUTH(username, password) => {
                        let valid = USERS
                            .get(&username)
                            .map(|user| {
                                user.nopass
                                    || user.passwords.contains(&sha256_hex(password.as_bytes()))
                            })
                            .unwrap_or(false);

                        if valid {
                            authenticated_user = Some(username);
                            Value::String("OK".to_string())
                        } else {
                            Value::Error(
                                "WRONGPASS invalid username-password pair or user is disabled."
                                    .to_string(),
                            )
                        }
                    }
                    ACL(ref subcommand, _) if subcommand == "WHOAMI" => {
                        let username = authenticated_user.as_deref().unwrap_or("default");
                        Value::BufBulk(username.as_bytes().to_vec())
                    }
                    cmd if in_multi => {
                        queue.push(cmd);
                        Value::String("QUEUED".to_string())
                    }
                    cmd => {
                        let should_propagate = is_write_command(&cmd);
                        let resp = execute_command(cmd).await;
                        if should_propagate {
                            append_to_aof(&raw_cmd).await;
                            propagate(&raw_cmd).await;
                        }
                        resp
                    }
                },

                Err(err) => {
                    dbg!(err);
                    Value::Error("INVALID COMMAND3".to_string())
                }
            };

            stream.write_all(&encode(&resp)).await?;
        }
    }
    for channel in subscribed_channels {
        if let Some(mut subs) = CHANNELS.get_mut(&channel) {
            subs.remove(&client_id);
        }
    }

    Ok(())
}

async fn execute_command(cmd: Command) -> Value {
    match cmd {
        PING => Value::String("PONG".to_string()),
        ECHO(val) => val,
        GET(key) => resp_to_bytes(key)
            .and_then(|k| STORE.get(&k))
            .map(|t| Value::BufBulk(t.to_vec()))
            .unwrap_or(Value::Null),
        SET { key, value, ex, px } => {
            STORE.insert(key.clone(), value);
            bump_version(&key);
            let ttl = ex
                .map(Duration::from_secs)
                .or_else(|| px.map(Duration::from_millis));

            if let Some(ttl) = ttl {
                tokio::spawn(async move {
                    sleep(ttl).await;
                    STORE.remove(&key);
                    bump_version(&key);
                });
            }
            Value::String("OK".to_string())
        }
        RPUSH(key, val) => {
            let mut vec = LIST.entry(key.clone()).or_default();
            vec.extend(val);
            let len = vec.len() as i64;
            drop(vec);
            bump_version(&key);

            if let Some(n) = NOTIFY.get(&key) {
                n.notify_one();
            }

            Value::Integer(len)
        }
        LPUSH(key, val) => {
            let mut vec = LIST.entry(key.clone()).or_default();
            for v in val {
                vec.insert(0, v);
            }
            let len = vec.len() as i64;
            drop(vec);
            bump_version(&key);

            if let Some(n) = NOTIFY.get(&key) {
                n.notify_one();
            }

            Value::Integer(len)
        }
        LLEN(key) => {
            let len = LIST.get(&key).map(|v| v.len()).unwrap_or(0);
            Value::Integer(len as i64)
        }
        LRANGE { key, start, end } => 'arm: {
            let Some(list) = LIST.get(&key) else {
                break 'arm Value::Array(Vec::new());
            };
            let len = list.len() as isize;
            if len == 0 {
                break 'arm Value::Array(Vec::new());
            }

            let mut s = if start < 0 { len + start } else { start };
            let mut e = if end < 0 { len + end } else { end };
            if s < 0 {
                s = 0;
            }
            if e >= len {
                e = len - 1;
            }
            if s >= len || e < 0 || s > e {
                break 'arm Value::Array(Vec::new());
            }
            let items = list[(s as usize)..=(e as usize)]
                .iter()
                .map(|b| Value::BufBulk(b.to_vec()))
                .collect();

            Value::Array(items)
        }
        LPOP(key, num) => 'arm: {
            let Some(mut list) = LIST.get_mut(&key) else {
                break 'arm Value::Null;
            };
            if list.is_empty() {
                drop(list);
                LIST.remove(&key);
                break 'arm Value::Null;
            }

            if let Some(num) = num {
                let mut v = vec![];
                for _ in 0..num.min(list.len()) {
                    let val = list.remove(0);
                    v.push(Value::BufBulk(val.to_vec()));
                }
                if list.is_empty() {
                    drop(list);
                    LIST.remove(&key);
                } else {
                    drop(list);
                }
                bump_version(&key);
                break 'arm Value::Array(v);
            } else {
                let val = list.remove(0);
                if list.is_empty() {
                    drop(list);
                    LIST.remove(&key);
                } else {
                    drop(list);
                }
                bump_version(&key);
                break 'arm Value::BufBulk(val.to_vec());
            }
        }
        BLPOP {
            keys,
            timeout: secs,
        } => 'arm: {
            for key in &keys {
                if let Some(mut list) = LIST.get_mut(key) {
                    if !list.is_empty() {
                        let val = list.remove(0);
                        if list.is_empty() {
                            drop(list);
                            LIST.remove(key);
                        } else {
                            drop(list);
                        }
                        bump_version(key);
                        break 'arm Value::Array(vec![
                            Value::BufBulk(key.to_vec()),
                            Value::BufBulk(val.to_vec()),
                        ]);
                    }
                }
            }

            let key = &keys[0];
            let notify = NOTIFY
                .entry(key.clone())
                .or_insert_with(|| Arc::new(Notify::new()))
                .clone();

            let mut popped = None;
            let wait = async {
                loop {
                    let notified = notify.notified();

                    if let Some(mut list) = LIST.get_mut(key) {
                        if !list.is_empty() {
                            let val = list.remove(0);
                            if list.is_empty() {
                                drop(list);
                                LIST.remove(key);
                            } else {
                                drop(list);
                            }
                            bump_version(key);
                            popped = Some(val);
                            break;
                        }
                    }

                    notified.await;
                }
            };

            if secs == 0.0 {
                wait.await;
            } else if timeout(Duration::from_secs_f64(secs), wait).await.is_err() {
                break 'arm Value::NullArray;
            }

            let val = popped.unwrap();
            Value::Array(vec![
                Value::BufBulk(key.to_vec()),
                Value::BufBulk(val.to_vec()),
            ])
        }
        TYPE(key) => {
            if STORE.contains_key(&key) {
                Value::String("string".to_string())
            } else if LIST.contains_key(&key) {
                Value::String("list".to_string())
            } else if STREAM.contains_key(&key) {
                Value::String("stream".to_string())
            } else {
                Value::String("none".to_string())
            }
        }
        XADD { key, id, fields } => 'arm: {
            let id_str = match std::str::from_utf8(&id) {
                Ok(s) => s,
                Err(_) => {
                    break 'arm Value::Error(
                        "ERR Invalid stream ID specified as stream command argument".to_string(),
                    );
                }
            };

            let mut stream = STREAM.entry(key.clone()).or_default();
            let last_id = stream.last().map(|e| e.id);

            let (ms, seq) = if id_str == "*" {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64;

                match last_id {
                    Some((last_ms, last_seq)) if now_ms <= last_ms => (last_ms, last_seq + 1),
                    _ => (now_ms, 0),
                }
            } else {
                let Some((ms_str, seq_str)) = id_str.split_once('-') else {
                    break 'arm Value::Error(
                        "ERR Invalid stream ID specified as stream command argument".to_string(),
                    );
                };

                let Ok(ms) = ms_str.parse::<u64>() else {
                    break 'arm Value::Error(
                        "ERR Invalid stream ID specified as stream command argument".to_string(),
                    );
                };

                let seq = if seq_str == "*" {
                    match last_id {
                        Some((last_ms, last_seq)) if ms == last_ms => last_seq + 1,
                        _ if ms == 0 => 1,
                        _ => 0,
                    }
                } else {
                    match seq_str.parse::<u64>() {
                        Ok(s) => s,
                        Err(_) => {
                            break 'arm Value::Error(
                                "ERR Invalid stream ID specified as stream command argument"
                                    .to_string(),
                            );
                        }
                    }
                };

                (ms, seq)
            };

            if ms == 0 && seq == 0 {
                break 'arm Value::Error(
                    "ERR The ID specified in XADD must be greater than 0-0".to_string(),
                );
            }

            if let Some(last) = last_id {
                if (ms, seq) <= last {
                    break 'arm Value::Error(
                        "ERR The ID specified in XADD is equal or smaller than the target stream top item".to_string(),
                    );
                }
            }

            stream.push(StreamEntry {
                id: (ms, seq),
                fields,
            });
            drop(stream);
            bump_version(&key);

            if let Some(n) = STREAM_NOTIFY.get(&key) {
                n.notify_waiters();
            }

            Value::BufBulk(format!("{}-{}", ms, seq).into_bytes())
        }
        XRANGE { key, start, end } => 'arm: {
            let Some(stream) = STREAM.get(&key) else {
                break 'arm Value::Array(Vec::new());
            };

            let start_str = match std::str::from_utf8(&start) {
                Ok(s) => s,
                Err(_) => {
                    break 'arm Value::Error(
                        "ERR Invalid stream ID specified as stream command argument".to_string(),
                    );
                }
            };
            let end_str = match std::str::from_utf8(&end) {
                Ok(s) => s,
                Err(_) => {
                    break 'arm Value::Error(
                        "ERR Invalid stream ID specified as stream command argument".to_string(),
                    );
                }
            };

            let start_id: (u64, u64) = if start_str == "-" {
                (0, 0)
            } else if let Some((ms, seq)) = start_str.split_once('-') {
                let (Ok(ms), Ok(seq)) = (ms.parse::<u64>(), seq.parse::<u64>()) else {
                    break 'arm Value::Error(
                        "ERR Invalid stream ID specified as stream command argument".to_string(),
                    );
                };
                (ms, seq)
            } else {
                let Ok(ms) = start_str.parse::<u64>() else {
                    break 'arm Value::Error(
                        "ERR Invalid stream ID specified as stream command argument".to_string(),
                    );
                };
                (ms, 0)
            };

            let end_id: (u64, u64) = if end_str == "+" {
                (u64::MAX, u64::MAX)
            } else if let Some((ms, seq)) = end_str.split_once('-') {
                let (Ok(ms), Ok(seq)) = (ms.parse::<u64>(), seq.parse::<u64>()) else {
                    break 'arm Value::Error(
                        "ERR Invalid stream ID specified as stream command argument".to_string(),
                    );
                };
                (ms, seq)
            } else {
                let Ok(ms) = end_str.parse::<u64>() else {
                    break 'arm Value::Error(
                        "ERR Invalid stream ID specified as stream command argument".to_string(),
                    );
                };
                (ms, u64::MAX)
            };

            let mut results = Vec::new();
            for entry in stream.iter() {
                if entry.id >= start_id && entry.id <= end_id {
                    let id_str = format!("{}-{}", entry.id.0, entry.id.1);
                    let mut kv_array = Vec::with_capacity(entry.fields.len() * 2);
                    for (f, v) in &entry.fields {
                        kv_array.push(Value::BufBulk(f.to_vec()));
                        kv_array.push(Value::BufBulk(v.to_vec()));
                    }
                    results.push(Value::Array(vec![
                        Value::BufBulk(id_str.into_bytes()),
                        Value::Array(kv_array),
                    ]));
                }
            }

            Value::Array(results)
        }
        XREAD { block, streams } => 'arm: {
            // 1. Resolve all stream IDs upfront (handles `$` -> current last ID)
            let mut resolved = Vec::with_capacity(streams.len());
            for (key, id) in &streams {
                let id_str = match std::str::from_utf8(id) {
                    Ok(s) => s,
                    Err(_) => {
                        break 'arm Value::Error(
                            "ERR Invalid stream ID specified as stream command argument"
                                .to_string(),
                        );
                    }
                };

                let min_id = if id_str == "$" {
                    STREAM
                        .get(key)
                        .and_then(|s| s.last().map(|e| e.id))
                        .unwrap_or((0, 0))
                } else {
                    let Some((ms_str, seq_str)) = id_str.split_once('-') else {
                        break 'arm Value::Error(
                            "ERR Invalid stream ID specified as stream command argument"
                                .to_string(),
                        );
                    };
                    let (Ok(ms), Ok(seq)) = (ms_str.parse::<u64>(), seq_str.parse::<u64>()) else {
                        break 'arm Value::Error(
                            "ERR Invalid stream ID specified as stream command argument"
                                .to_string(),
                        );
                    };
                    (ms, seq)
                };

                resolved.push((key.clone(), min_id));
            }

            // Helper closure to query matching entries across all streams
            let read_streams = || {
                let mut result = Vec::new();
                for (key, min_id) in &resolved {
                    let Some(stream) = STREAM.get(key) else {
                        continue;
                    };
                    let mut entries = Vec::new();
                    for entry in stream.iter() {
                        if entry.id > *min_id {
                            let entry_id_str = format!("{}-{}", entry.id.0, entry.id.1);
                            let mut kv_array = Vec::with_capacity(entry.fields.len() * 2);
                            for (f, v) in &entry.fields {
                                kv_array.push(Value::BufBulk(f.to_vec()));
                                kv_array.push(Value::BufBulk(v.to_vec()));
                            }
                            entries.push(Value::Array(vec![
                                Value::BufBulk(entry_id_str.into_bytes()),
                                Value::Array(kv_array),
                            ]));
                        }
                    }
                    if !entries.is_empty() {
                        result.push(Value::Array(vec![
                            Value::BufBulk(key.to_vec()),
                            Value::Array(entries),
                        ]));
                    }
                }
                result
            };

            // 2. Fast path: return immediately if data is already available
            let result = read_streams();
            if !result.is_empty() {
                break 'arm Value::Array(result);
            }

            // 3. If not blocking, return null array immediately
            let Some(ms) = block else {
                break 'arm Value::NullArray;
            };

            // 4. Block on the first stream's notifier (matching your BLPOP pattern)
            let key = &resolved[0].0;
            let notify = STREAM_NOTIFY
                .entry(key.clone())
                .or_insert_with(|| Arc::new(Notify::new()))
                .clone();

            let mut final_result = Vec::new();
            let wait = async {
                loop {
                    let notified = notify.notified();
                    let res = read_streams();
                    if !res.is_empty() {
                        final_result = res;
                        break;
                    }
                    notified.await;
                }
            };

            if ms == 0 {
                wait.await;
            } else if timeout(Duration::from_millis(ms), wait).await.is_err() {
                break 'arm Value::NullArray;
            }

            Value::Array(final_result)
        }
        INCR(key) => 'arm: {
            let mut entry = STORE.entry(key.clone()).or_insert_with(|| Bytes::from("0"));

            let Ok(val_str) = std::str::from_utf8(entry.value()) else {
                break 'arm Value::Error("ERR value is not an integer or out of range".to_string());
            };

            let Ok(num) = val_str.parse::<i64>() else {
                break 'arm Value::Error("ERR value is not an integer or out of range".to_string());
            };

            let new_num = num + 1;
            *entry.value_mut() = Bytes::from(new_num.to_string());
            drop(entry);
            bump_version(&key);
            Value::Integer(new_num)
        }
        INFO(_section) => {
            if *IS_SLAVE.get().unwrap_or(&false) {
                Value::BufBulk(b"role:slave".to_vec())
            } else {
                let info = concat!(
                    "role:master\r\n",
                    "master_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\n",
                    "master_repl_offset:0"
                );
                Value::BufBulk(info.as_bytes().to_vec())
            }
        }
        REPLCONF => Value::String("OK".to_string()),
        WAIT {
            numreplicas,
            timeout: timeout_ms,
        } => 'arm: {
            let target_offset = MASTER_OFFSET.load(Ordering::SeqCst);

            let (total_replicas, already_acked) = {
                let replicas = REPLICAS.lock().await;
                let count = replicas
                    .iter()
                    .filter(|r| r.ack_offset.load(Ordering::SeqCst) >= target_offset)
                    .count();
                (replicas.len(), count)
            };

            // Fast paths: no replicas, no pending writes, or enough already synced
            if total_replicas == 0 || target_offset == 0 || already_acked >= numreplicas {
                break 'arm Value::Integer(if target_offset == 0 {
                    total_replicas as i64
                } else {
                    already_acked as i64
                });
            }

            // Ask all replicas for their current offset
            let getack = encode(&Value::Array(vec![
                Value::BufBulk(b"REPLCONF".to_vec()),
                Value::BufBulk(b"GETACK".to_vec()),
                Value::BufBulk(b"*".to_vec()),
            ]));
            {
                let mut replicas = REPLICAS.lock().await;
                let mut alive = Vec::with_capacity(replicas.len());
                for mut replica in replicas.drain(..) {
                    if replica.writer.write_all(&getack).await.is_ok() {
                        alive.push(replica);
                    }
                }
                *replicas = alive;
            }

            // Wait until `numreplicas` ACK >= `target_offset`, or timeout expires
            let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
            let mut acked = 0;
            loop {
                let notified = ACK_NOTIFY.notified();
                {
                    let replicas = REPLICAS.lock().await;
                    acked = replicas
                        .iter()
                        .filter(|r| r.ack_offset.load(Ordering::SeqCst) >= target_offset)
                        .count();
                }
                if acked >= numreplicas {
                    break;
                }
                if tokio::time::timeout_at(deadline, notified).await.is_err() {
                    break;
                }
            }

            // GETACK itself counts toward the master's offset for subsequent WAITs
            MASTER_OFFSET.fetch_add(getack.len(), Ordering::SeqCst);

            Value::Integer(acked as i64)
        }
        CONFIG(param) => {
            let value = match param.to_ascii_lowercase().as_str() {
                "dir" => RDB_DIR.get().cloned(),
                "dbfilename" => RDB_FILENAME.get().cloned(),
                "appendonly" => APPENDONLY.get().cloned(),
                "appenddirname" => APPENDDIRNAME.get().cloned(),
                "appendfilename" => APPENDFILENAME.get().cloned(),
                "appendfsync" => APPENDFSYNC.get().cloned(),
                _ => None,
            };

            match value {
                Some(val) => Value::Array(vec![
                    Value::BufBulk(param.to_ascii_lowercase().into_bytes()),
                    Value::BufBulk(val.into_bytes()),
                ]),
                None => Value::Array(vec![]),
            }
        }
        KEYS(pattern) => {
            if pattern == "*" {
                let keys: Vec<Value> = STORE
                    .iter()
                    .map(|entry| Value::BufBulk(entry.key().to_vec()))
                    .collect();
                Value::Array(keys)
            } else {
                Value::Array(Vec::new())
            }
        }
        PUBLISH(channel, message) => {
            let payload = encode(&Value::Array(vec![
                Value::BufBulk(b"message".to_vec()),
                Value::BufBulk(channel.as_bytes().to_vec()),
                Value::BufBulk(message.into_bytes()),
            ]));

            let count = if let Some(subs) = CHANNELS.get(&channel) {
                for sender in subs.values() {
                    let _ = sender.send(payload.clone());
                }
                subs.len()
            } else {
                0
            };

            Value::Integer(count as i64)
        }
        ACL(subcommand, sub_args) => match subcommand.as_str() {
            "WHOAMI" => Value::BufBulk(b"default".to_vec()),
            "GETUSER" => {
                let Some(username) = sub_args.first() else {
                    return Value::Error(
                        "ERR wrong number of arguments for 'acl|getuser' command".to_string(),
                    );
                };

                let Some(user) = USERS.get(username) else {
                    return Value::Null;
                };

                let mut flags = Vec::new();
                if user.nopass {
                    flags.push(Value::BufBulk(b"nopass".to_vec()));
                }

                let passwords = user
                    .passwords
                    .iter()
                    .map(|p| Value::BufBulk(p.as_bytes().to_vec()))
                    .collect();

                Value::Array(vec![
                    Value::BufBulk(b"flags".to_vec()),
                    Value::Array(flags),
                    Value::BufBulk(b"passwords".to_vec()),
                    Value::Array(passwords),
                ])
            }
            "SETUSER" => {
                let Some(username) = sub_args.first() else {
                    return Value::Error(
                        "ERR wrong number of arguments for 'acl|setuser' command".to_string(),
                    );
                };

                let mut user = USERS.entry(username.clone()).or_insert_with(|| User {
                    nopass: false,
                    passwords: Vec::new(),
                });

                for rule in &sub_args[1..] {
                    if let Some(password) = rule.strip_prefix('>') {
                        let hash = sha256_hex(password.as_bytes());
                        user.nopass = false;
                        if !user.passwords.contains(&hash) {
                            user.passwords.push(hash);
                        }
                    }
                }

                Value::String("OK".to_string())
            }
            _ => Value::Error(format!(
                "ERR unknown subcommand '{}'. Try ACL HELP.",
                subcommand
            )),
        },

        MULTI | EXEC | DISCARD | WATCH(_) | UNWATCH | PSYNC | SUBSCRIBE(_) | UNSUBSCRIBE(_)
        | AUTH(_, _) => {
            unreachable!()
        }
    }
}

fn resp_to_bytes(val: Value) -> Option<Bytes> {
    match val {
        Value::String(s) | Value::Bulk(s) => Some(Bytes::from(s)),
        Value::BufBulk(buf) => Some(Bytes::from(buf)),
        Value::Integer(i) => Some(Bytes::from(i.to_string())),
        _ => None,
    }
}

fn parse_replconf_ack(val: &Value) -> Option<usize> {
    fn to_str(v: &Value) -> Option<&str> {
        match v {
            Value::Bulk(s) | Value::String(s) => Some(s.as_str()),
            Value::BufBulk(b) => std::str::from_utf8(b).ok(),
            _ => None,
        }
    }

    let Value::Array(items) = val else {
        return None;
    };
    if items.len() < 3 {
        return None;
    }

    let cmd = to_str(&items[0])?;
    let sub = to_str(&items[1])?;
    let off = to_str(&items[2])?;
    if cmd.eq_ignore_ascii_case("REPLCONF") && sub.eq_ignore_ascii_case("ACK") {
        off.parse::<usize>().ok()
    } else {
        None
    }
}