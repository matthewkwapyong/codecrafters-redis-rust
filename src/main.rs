#![allow(unused_imports)]
use anyhow::Result;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;

// use r::resp2::{self, Frame};
extern crate resp;
use resp::{Decoder, Value, encode, encode_slice};

use bytes::Bytes;
use std::io::{self, BufRead, BufReader};

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut _stream) => {
                thread::spawn(move || {
                    println!("accepted new connection");
                    loop {
                        let buf_reader = BufReader::new(&mut _stream);
                        let mut decoder = Decoder::new(buf_reader);

                        let resp = if let Ok(val) = decoder.decode() {
                        	println!("{:?}",val);
                            let (command, args) = extract_command(val).unwrap();
                        	println!("{:?} {:?}",command,args);
                            match command.as_str() {
                                "ping" => Value::String("PONG".to_string()),
                                "echo" => args.first().unwrap().clone(),
                                _ => break,
                            }
                        } else {
                            break;
                        };
                        let enc = encode(&resp);
                        _stream.write_all(&enc).unwrap();
                    }
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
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
