#![allow(unused_imports)]
use anyhow::Result;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use tokio::net::TcpStream;
mod command;
use command::{Command, Command::*, Entry};
mod parser;
// use r::resp2::{self, Frame};
extern crate resp;
use resp::{Decoder, Value, encode, encode_slice};

use bytes::Bytes;
use std::io::{self, BufRead, BufReader};

use dashmap::DashMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use crate::command::Command::PING;

static STORE: LazyLock<DashMap<Bytes, Entry>> = LazyLock::new(DashMap::new);
static LIST: LazyLock<DashMap<Bytes, Vec<Bytes>>> = LazyLock::new(DashMap::new);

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
            match Command::extract_command(val) {
                Ok(command) => match command {
                    PING => Value::String("PONG".to_string()),
                    ECHO(val) => val,
                    GET(key) => {
                        let v = match STORE.get(&resp_to_bytes(key).unwrap()) {
                            Some(val) => {
                                let expired = val
                                    .expires_at
                                    .map_or(false, |expires| expires <= Instant::now());
                                if expired {
                                    Value::Null
                                } else {
                                    Value::BufBulk(val.value.to_vec())
                                }
                            }
                            None => Value::Null,
                        };
                        v
                    }
                    SET(k, v) => {
                        STORE.insert(k, v);
                        Value::String("OK".to_string())
                    }
                    RPUSH(key, val) => {
                        let mut vec = LIST.entry(Bytes::copy_from_slice(&key)).or_default();
                        vec.extend(val.iter().map(|x| Bytes::copy_from_slice(x)));
                        println!("{:?}", vec.value());
                        Value::Integer(vec.len() as i64)
                    }
                    _ => Value::Error("INVALID COMMAND".to_string()),
                },
                Err(err) =>{
               	dbg!(err);
                Value::Error("INVALID COMMAND3".to_string())},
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
fn resp_to_string(value: Value) -> Result<String> {
    match value {
        Value::Bulk(s) => Ok(s),
        Value::String(s) => Ok(s),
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
