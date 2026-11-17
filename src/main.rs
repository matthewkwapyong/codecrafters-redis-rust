#![allow(unused_imports)]
use anyhow::Result;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use tokio::net::TcpStream;

// use r::resp2::{self, Frame};
extern crate resp;
use resp::{Decoder, Value, encode, encode_slice};

use bytes::Bytes;
use std::io::{self, BufRead, BufReader};

use dashmap::DashMap;
use std::sync::LazyLock;

static STORE: LazyLock<DashMap<Bytes, Bytes>> = LazyLock::new(DashMap::new);

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut _stream) => {
                thread::spawn(move || {
                    handle_connection(_stream);
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn handle_connection(mut stream: std::net::TcpStream) {
    println!("accepted new connection");
    loop {
        let buf_reader = BufReader::new(&mut stream);
        let mut decoder = Decoder::new(buf_reader);

        let resp = if let Ok(val) = decoder.decode() {
            let (command, args) = extract_command(val).unwrap();
            match command.as_str() {
                "PING" => Value::String("PONG".to_string()),
                "ECHO" => args.first().unwrap().clone(),
                "SET" => {
                    if let (Some(key), Some(data)) = (args.first().cloned(), args.get(1).cloned()) {
                        if let (Some(k), Some(v)) = (resp_to_bytes(key), resp_to_bytes(data)) {
                            STORE.insert(k, v);
                            Value::String("OK".to_string())
                        } else {
                            Value::Error("ERR invalid key or value type".to_string())
                        }
                    } else {
                        Value::Error("ERR wrong number of arguments for 'set' command".to_string())
                    }
                }
                "GET" => {
                    let k = args.first().unwrap().clone();
                    match STORE.get(&resp_to_bytes(k).unwrap()) {
                        Some(val) => Value::BufBulk(val.to_vec()),
                        None => Value::Null,
                    }
                }
                _ => break,
            }
        } else {
            break;
        };
        let enc = encode(&resp);
        stream.write_all(&enc).unwrap();
    }
}
fn extract_command(value: Value) -> Result<(String, Vec<Value>)> {
    match value {
        Value::Array(a) => Ok((
            unpack_bulk_str(a.first().unwrap().clone())?,
            a.into_iter().skip(1).collect(),
        )),
        _ => Err(anyhow::anyhow!("Unexpected command format")),
    }
}

fn unpack_bulk_str(value: Value) -> Result<String> {
    match value {
        Value::Bulk(s) => Ok(s),
        _ => Err(anyhow::anyhow!("Expected command to be a bulk string")),
    }
}
fn resp_to_bytes(val: Value) -> Option<Bytes> {
    match val {
        // Zero-copy conversion from owned String or Vec<u8>
        Value::String(s) | Value::Bulk(s) => Some(Bytes::from(s)),
        Value::BufBulk(buf) => Some(Bytes::from(buf)),

        // Format integers into bytes
        Value::Integer(i) => Some(Bytes::from(i.to_string())),

        // Ignore Null, Error, or Array variants (or handle as needed)
        _ => None,
    }
}
