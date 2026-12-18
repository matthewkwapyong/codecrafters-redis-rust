use anyhow::Result;
use bytes::{Buf, Bytes, BytesMut};
use dashmap::DashMap;
use resp::{Decoder, Value, encode};
use std::io::{BufReader, Cursor};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

mod command;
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

#[tokio::main]
async fn main() -> Result<()> {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 6379)).await?;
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

async fn handle_connection(mut stream: TcpStream) -> Result<()> {
    println!("accepted new connection");

    let mut buf = BytesMut::with_capacity(4096);
    let mut in_multi = false;
    let mut queue: Vec<Command> = Vec::new();

    loop {
        if stream.read_buf(&mut buf).await? == 0 {
            break; // client closed connection
        }

        // Decode all complete commands currently in `buf`
        'main: loop {
            let mut cursor = Cursor::new(&buf[..]);
            let mut decoder = Decoder::new(BufReader::new(&mut cursor));

            let Ok(val) = decoder.decode() else {
                break; // incomplete frame; wait for more bytes
            };

            let consumed = cursor.position() as usize;
            buf.advance(consumed);

            let resp = match Command::extract_command(val) {
                Ok(command) => match command {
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
                            queue.clear(); // In the next stage ("Executing a transaction"), you'll loop and run these
                            Value::Array(Vec::new())
                        }
                    }
                    cmd if in_multi => {
                        queue.push(cmd);
                        Value::String("QUEUED".to_string())
                    }
                    cmd => match cmd {
                        PING => Value::String("PONG".to_string()),
                        ECHO(val) => val,
                        GET(key) => resp_to_bytes(key)
                            .and_then(|k| STORE.get(&k))
                            .map(|t| Value::BufBulk(t.to_vec()))
                            .unwrap_or(Value::Null),
                        SET { key, value, ex, px } => {
                            STORE.insert(key.clone(), value);
                            let ttl = ex
                                .map(Duration::from_secs)
                                .or_else(|| px.map(Duration::from_millis));

                            if let Some(ttl) = ttl {
                                tokio::spawn(async move {
                                    sleep(ttl).await;
                                    STORE.remove(&key);
                                });
                            }
                            Value::String("OK".to_string())
                        }
                        RPUSH(key, val) => {
                            let mut vec = LIST.entry(key.clone()).or_default();
                            vec.extend(val);
                            let len = vec.len() as i64;
                            drop(vec);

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
                                }
                                break 'arm Value::Array(v);
                            } else {
                                let val = list.remove(0);
                                if list.is_empty() {
                                    drop(list);
                                    LIST.remove(&key);
                                }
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
                                        }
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
                                            }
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
                                    break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
                                }
                            };

                            let mut stream = STREAM.entry(key.clone()).or_default();
                            let last_id = stream.last().map(|e| e.id);

                            let (ms, seq) = if id_str == "*" {
                                let now_ms = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap()
                                    .as_millis()
                                    as u64;

                                match last_id {
                                    Some((last_ms, last_seq)) if now_ms <= last_ms => {
                                        (last_ms, last_seq + 1)
                                    }
                                    _ => (now_ms, 0),
                                }
                            } else {
                                let Some((ms_str, seq_str)) = id_str.split_once('-') else {
                                    break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
                                };

                                let Ok(ms) = ms_str.parse::<u64>() else {
                                    break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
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
                                            break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
                                        }
                                    }
                                };

                                (ms, seq)
                            };

                            if ms == 0 && seq == 0 {
                                break 'arm Value::Error(
                                    "ERR The ID specified in XADD must be greater than 0-0"
                                        .to_string(),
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
                                    break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
                                }
                            };
                            let end_str = match std::str::from_utf8(&end) {
                                Ok(s) => s,
                                Err(_) => {
                                    break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
                                }
                            };

                            let start_id: (u64, u64) = if start_str == "-" {
                                (0, 0)
                            } else if let Some((ms, seq)) = start_str.split_once('-') {
                                let (Ok(ms), Ok(seq)) = (ms.parse::<u64>(), seq.parse::<u64>())
                                else {
                                    break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
                                };
                                (ms, seq)
                            } else {
                                let Ok(ms) = start_str.parse::<u64>() else {
                                    break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
                                };
                                (ms, 0)
                            };

                            let end_id: (u64, u64) = if end_str == "+" {
                                (u64::MAX, u64::MAX)
                            } else if let Some((ms, seq)) = end_str.split_once('-') {
                                let (Ok(ms), Ok(seq)) = (ms.parse::<u64>(), seq.parse::<u64>())
                                else {
                                    break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
                                };
                                (ms, seq)
                            } else {
                                let Ok(ms) = end_str.parse::<u64>() else {
                                    break 'arm Value::Error("ERR Invalid stream ID specified as stream command argument".to_string());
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
                                    let (Ok(ms), Ok(seq)) =
                                        (ms_str.parse::<u64>(), seq_str.parse::<u64>())
                                    else {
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
                                            let entry_id_str =
                                                format!("{}-{}", entry.id.0, entry.id.1);
                                            let mut kv_array =
                                                Vec::with_capacity(entry.fields.len() * 2);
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
                                stream.write_all(b"*-1\r\n").await?;
                                continue 'main;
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
                                stream.write_all(b"*-1\r\n").await?;
                                continue 'main;
                            }

                            Value::Array(final_result)
                        }
                        INCR(key) => 'arm: {
                            let mut entry = STORE.entry(key).or_insert_with(|| Bytes::from("0"));

                            let Ok(val_str) = std::str::from_utf8(entry.value()) else {
                                break 'arm Value::Error(
                                    "ERR value is not an integer or out of range".to_string(),
                                );
                            };

                            let Ok(num) = val_str.parse::<i64>() else {
                                break 'arm Value::Error(
                                    "ERR value is not an integer or out of range".to_string(),
                                );
                            };

                            let new_num = num + 1;
                            *entry.value_mut() = Bytes::from(new_num.to_string());
                            Value::Integer(new_num)
                        }
                        MULTI => {
                            in_multi = true;
                            Value::String("OK".to_string())
                        }
                        EXEC => 'arm: {
                            if in_multi {
                                if queue.is_empty() {
                                    in_multi = false;
                                    break 'arm Value::Array([].to_vec());
                                }
                                in_multi = false;
                            }
                            Value::Error("ERR EXEC without MULTI".to_string())
                        }
                    },
                    _ => Value::Error("INVALID COMMAND".to_string()),
                },

                Err(err) => {
                    dbg!(err);
                    Value::Error("INVALID COMMAND3".to_string())
                }
            };

            stream.write_all(&encode(&resp)).await?;
        }
    }

    Ok(())
}

fn resp_to_bytes(val: Value) -> Option<Bytes> {
    match val {
        Value::String(s) | Value::Bulk(s) => Some(Bytes::from(s)),
        Value::BufBulk(buf) => Some(Bytes::from(buf)),
        Value::Integer(i) => Some(Bytes::from(i.to_string())),
        _ => None,
    }
}
