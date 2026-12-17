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

static STORE: LazyLock<DashMap<Bytes, Bytes>> = LazyLock::new(DashMap::new);
static LIST: LazyLock<DashMap<Bytes, Vec<Bytes>>> = LazyLock::new(DashMap::new);
static NOTIFY: LazyLock<DashMap<Bytes, Arc<Notify>>> = LazyLock::new(DashMap::new);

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

    loop {
        if stream.read_buf(&mut buf).await? == 0 {
            break; // client closed connection
        }

        // Decode all complete commands currently in `buf`
        loop {
            let mut cursor = Cursor::new(&buf[..]);
            let mut decoder = Decoder::new(BufReader::new(&mut cursor));

            let Ok(val) = decoder.decode() else {
                break; // incomplete frame; wait for more bytes
            };

            let consumed = cursor.position() as usize;
            buf.advance(consumed);

            let resp = match Command::extract_command(val) {
                Ok(command) => match command {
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
                        } else {
                            Value::String("none".to_string())
                        }
                    }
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
