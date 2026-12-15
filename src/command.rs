use anyhow::Result;
use bytes::Bytes;
use resp::{Decoder, Value, encode, encode_slice};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct Entry {
    pub value: Bytes,
    pub expires_at: Option<Instant>,
}
impl Entry {
    pub fn new(value: Bytes, expires_at: Option<Instant>) -> Self {
        Self { value, expires_at }
    }
}
pub enum Command {
    PING,
    ECHO(Value),
    SET(Bytes, Entry),
    GET(Value),
    RPUSH(Bytes, Vec<Bytes>),
}

impl Command {
    pub fn extract_command(value: Value) -> Result<Command> {
        if let Value::Array(args) = value {
            let command = unpack_bulk_str(&args[0]).unwrap();
            let a = match command.as_str() {
                "PING" => Ok(Command::PING),
                "ECHO" => Ok(Command::ECHO(args[2].clone())),
                "GET" => {
                    let k = args.first().unwrap().clone();
                    Ok(Command::GET((k)))
                }
                "SET" => {
                    // let arg = args.into_iter().skip(1).collect();
                    let (key, Some(data)) = (&args[1], args.get(2).cloned()) else {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'set' command".to_string(),
                        ));
                    };
                    if let (Some(k), Some(v)) =
                        (resp_to_bytes(key.clone()), resp_to_bytes(data.clone()))
                    {
                        let expires_at = match (args.get(3), args.get(4)) {
                            (Some(opt), Some(val)) => {
                                let opt_str = resp_to_string(&opt.clone()).unwrap().to_uppercase();
                                let num = resp_to_string(&val)?.parse::<u64>()?;
                                
                                let duration = match opt_str.as_str() {
                                    "EX" => Duration::from_secs(num),
                                    "PX" => Duration::from_millis(num),
                                    _ => return Err(anyhow::anyhow!("ERR syntax error")),
                                };
                                Some(Instant::now() + duration)
                            }
                            (None, None) => None,
                            _ => return Err(anyhow::anyhow!("ERR syntax error")),
                        };
                        return Ok(Command::SET(
                            k,
                            Entry {
                                value: v,
                                expires_at,
                            },
                        ));
                    }
                    Err(anyhow::anyhow!("ERR invalid key or value type".to_string()))
                }
                "RPUSH" => {
                    let key = resp_to_bytes(args[1].clone())
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid key type"))?;

                    let values: Vec<Value> = args.into_iter().skip(2).collect();
                    if values.is_empty() {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'rpush' command"
                        ));
                    }
                    let vals: Vec<Bytes> = values
                        .iter()
                        .map(|s| resp_to_bytes(s.clone()))
                        .collect::<Option<_>>()
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid value type"))?;

                    return Ok(Command::RPUSH(key, vals));
                }
                _ => Err(anyhow::anyhow!("err")),
            };
            return a;
        }
        Err(anyhow::anyhow!("err"))
    }
}

fn unpack_bulk_str(value: &Value) -> Result<&String> {
    match value {
        Value::Bulk(s) => Ok(s),
        _ => Err(anyhow::anyhow!("Expected command to be a bulk string")),
    }
}

fn resp_to_string(value: &Value) -> Result<&String> {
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
