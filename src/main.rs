use anyhow::Result;
use bytes::{Buf, Bytes, BytesMut};
use dashmap::DashMap;
use resp::{Decoder, Value, encode};
use std::io::{BufReader, Cursor};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::LazyLock;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::sleep;

mod command;
use command::{Command, Command::*};

static STORE: LazyLock<DashMap<Bytes, Bytes>> = LazyLock::new(DashMap::new);
static LIST: LazyLock<DashMap<Bytes, Vec<Bytes>>> = LazyLock::new(DashMap::new);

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
                        let mut vec = LIST.entry(key).or_default();
                        vec.extend(val);
                        Value::Integer(vec.len() as i64)
                    }
                    LRANGE { key, start, end } => 'arm: {
                        let vec = LIST.entry(key).or_default();
                        if vec.len() == 0 || start >= vec.len() || start > end {
                            break 'arm Value::NullArray;
                        } else if end >= vec.len() {
                            let v = vec[start..]
                                .iter()
                                .map(|t| Value::BufBulk(t.to_vec()))
                                .collect();
                            break 'arm Value::Array(v);
                        } else {
                            let v = vec[start..=end]
                                .iter()
                                .map(|t| Value::BufBulk(t.to_vec()))
                                .collect();
                            break 'arm Value::Array(v);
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
