use anyhow::{Result, anyhow};
use bytes::Bytes;
use resp::Value;

pub enum Command {
    PING,
    ECHO(Value),
    SET {
        key: Bytes,
        value: Bytes,
        ex: Option<u64>,
        px: Option<u64>,
    },
    GET(Value),
    RPUSH(Bytes, Vec<Bytes>),
    LPUSH(Bytes, Vec<Bytes>),
    LLEN(Bytes),
    LRANGE {
        key: Bytes,
        start: isize,
        end: isize,
    },
    LPOP(Bytes, Option<usize>),
    BLPOP {
        keys: Vec<Bytes>,
        timeout: f64,
    },
    TYPE(Bytes),
    XADD {
        key: Bytes,
        id: Bytes,
        fields: Vec<(Bytes, Bytes)>,
    },
    XRANGE {
        key: Bytes,
        start: Bytes,
        end: Bytes,
    },
    XREAD {
        block: Option<u64>,
        streams: Vec<(Bytes, Bytes)>,
    },
    INCR(Bytes),
    MULTI,
    EXEC,
    DISCARD,
    WATCH(Vec<Bytes>),
    UNWATCH,
    INFO(Option<Bytes>),
    REPLCONF,
    PSYNC,
    WAIT {
        numreplicas: usize,
        timeout: u64,
    },
    CONFIG(String),
    KEYS(String),
    SUBSCRIBE(String),
    PUBLISH(String, String),
    UNSUBSCRIBE(Vec<String>),
    ACL(String, Vec<String>),
    AUTH(String, String),
}

impl Command {
    pub fn extract_command(value: Value) -> Result<Command> {
        if let Value::Array(mut args) = value {
            let command = unpack_bulk_str(&args[0]).unwrap();
            let a = match command.as_str() {
                "PING" => Ok(Command::PING),
                "ECHO" => Ok(Command::ECHO(args[1].clone())),
                "GET" => {
                    let k = args[1].clone();
                    Ok(Command::GET(k))
                }
                "SET" => {
                    // let arg = args.into_iter().skip(1).collect();
                    let (key, Some(data)) = (&args[1], args.get(2).cloned()) else {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'set' command".to_string(),
                        ));
                    };

                    if let (Some(key), Some(value)) =
                        (resp_to_bytes(key.clone()), resp_to_bytes(data.clone()))
                    {
                        let (mut ex, mut px) = (None, None);

                        match (args.get(3), args.get(4)) {
                            (Some(opt), Some(val)) => {
                                let opt_str = resp_to_string(&opt.clone()).unwrap().to_uppercase();
                                let num = resp_to_string(&val)?.parse::<u64>()?;
                                match opt_str.as_str() {
                                    "EX" => ex = Some(num),
                                    "PX" => px = Some(num),
                                    _ => return Err(anyhow::anyhow!("ERR syntax error")),
                                };
                            }
                            _ => {}
                        };
                        return Ok(Command::SET { key, value, ex, px });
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
                "LPUSH" => {
                    let key = resp_to_bytes(args[1].clone())
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid key type"))?;

                    let values: Vec<Value> = args.into_iter().skip(2).collect();
                    if values.is_empty() {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'lpush' command"
                        ));
                    }
                    let vals: Vec<Bytes> = values
                        .iter()
                        .map(|s| resp_to_bytes(s.clone()))
                        .collect::<Option<_>>()
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid value type"))?;

                    return Ok(Command::LPUSH(key, vals));
                }
                "LLEN" => {
                    let key = resp_to_bytes(args[1].clone())
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid key type"))?;

                    return Ok(Command::LLEN(key));
                }
                "LRANGE" => {
                    // let arg = args.into_iter().skip(1).collect();
                    let (Some(key), Some(start), Some(end)) = (
                        resp_to_bytes(args[1].clone()),
                        args.get(2).cloned(),
                        args.get(3).cloned(),
                    ) else {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'LRANGE' command".to_string(),
                        ));
                    };
                    let start = resp_to_string(&start)?.parse::<isize>()?;
                    let end = resp_to_string(&end)?.parse::<isize>()?;

                    return Ok(Command::LRANGE { key, start, end });
                }
                "LPOP" => {
                    let key = resp_to_bytes(args[1].clone())
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid key type"))?;
                    let mut num = None;
                    match args.get(2) {
                        Some(v) => num = Some(resp_to_string(v)?.parse::<usize>()?),
                        None => {}
                    };
                    Ok(Command::LPOP(key, num))
                }
                "GGET" => {
                    let k = args[1].clone();
                    Ok(Command::GET(k))
                }
                "BLPOP" => {
                    if args.len() < 3 {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'blpop' command"
                        ));
                    }

                    let timeout_val = args.pop().unwrap();
                    let timeout = resp_to_string(&timeout_val)?.parse::<f64>()?;

                    let values: Vec<Value> = args.into_iter().skip(1).collect();
                    let keys: Vec<Bytes> = values
                        .iter()
                        .map(|s| resp_to_bytes(s.clone()))
                        .collect::<Option<_>>()
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid key type"))?;

                    return Ok(Command::BLPOP { keys, timeout });
                }
                "TYPE" => {
                    let key = resp_to_bytes(args[1].clone())
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid key type"))?;

                    return Ok(Command::TYPE(key));
                }
                "XADD" => {
                    // XADD key id field value [field value ...]
                    if args.len() < 5 || (args.len() - 3) % 2 != 0 {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'xadd' command"
                        ));
                    }

                    let key = resp_to_bytes(args[1].clone())
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid key type"))?;
                    let id = resp_to_bytes(args[2].clone())
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid id type"))?;

                    let pairs: Vec<Value> = args.into_iter().skip(3).collect();
                    let mut fields = Vec::new();
                    for chunk in pairs.chunks(2) {
                        let field = resp_to_bytes(chunk[0].clone())
                            .ok_or_else(|| anyhow::anyhow!("ERR invalid field type"))?;
                        let value = resp_to_bytes(chunk[1].clone())
                            .ok_or_else(|| anyhow::anyhow!("ERR invalid value type"))?;
                        fields.push((field, value));
                    }

                    return Ok(Command::XADD { key, id, fields });
                }
                "XRANGE" => {
                    let (Some(key), Some(start), Some(end)) = (
                        resp_to_bytes(args[1].clone()),
                        args.get(2).cloned().and_then(resp_to_bytes),
                        args.get(3).cloned().and_then(resp_to_bytes),
                    ) else {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'xrange' command"
                        ));
                    };

                    return Ok(Command::XRANGE { key, start, end });
                }
                "XREAD" => {
                    // XREAD [BLOCK ms] STREAMS key1 [key2 ...] id1 [id2 ...]
                    if args.len() < 4 {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'xread' command"
                        ));
                    }

                    let mut idx = 1;
                    let mut block = None;

                    if resp_to_string(&args[idx])?.to_uppercase() == "BLOCK" {
                        let ms = resp_to_string(args.get(idx + 1).ok_or_else(|| {
                            anyhow::anyhow!("ERR wrong number of arguments for 'xread' command")
                        })?)?
                        .parse::<u64>()?;
                        block = Some(ms);
                        idx += 2;
                    }

                    let opt = resp_to_string(args.get(idx).ok_or_else(|| {
                        anyhow::anyhow!("ERR wrong number of arguments for 'xread' command")
                    })?)?
                    .to_uppercase();
                    if opt != "STREAMS" {
                        return Err(anyhow::anyhow!("ERR syntax error"));
                    }

                    let rest: Vec<Value> = args.into_iter().skip(idx + 1).collect();
                    if rest.is_empty() || rest.len() % 2 != 0 {
                        return Err(anyhow::anyhow!(
                            "ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified."
                        ));
                    }

                    let half = rest.len() / 2;
                    let mut streams = Vec::with_capacity(half);
                    for i in 0..half {
                        let key = resp_to_bytes(rest[i].clone())
                            .ok_or_else(|| anyhow::anyhow!("ERR invalid key type"))?;
                        let id = resp_to_bytes(rest[i + half].clone())
                            .ok_or_else(|| anyhow::anyhow!("ERR invalid id type"))?;
                        streams.push((key, id));
                    }

                    return Ok(Command::XREAD { block, streams });
                }
                "INCR" => {
                    let key = resp_to_bytes(args[1].clone())
                        .ok_or_else(|| anyhow::anyhow!("ERR invalid key type"))?;

                    return Ok(Command::INCR(key));
                }
                "MULTI" => Ok(Command::MULTI),
                "EXEC" => Ok(Command::EXEC),
                "DISCARD" => Ok(Command::DISCARD),
                "WATCH" => {
                    if args.len() < 2 {
                        return Err(anyhow::anyhow!(
                            "ERR wrong number of arguments for 'watch' command"
                        ));
                    }

                    let keys: Vec<Bytes> =
                        args.into_iter().skip(1).filter_map(resp_to_bytes).collect();

                    return Ok(Command::WATCH(keys));
                }
                "UNWATCH" => Ok(Command::UNWATCH),
                "INFO" => {
                    let section = args.get(1).cloned().and_then(resp_to_bytes);
                    return Ok(Command::INFO(section));
                }
                "REPLCONF" => Ok(Command::REPLCONF),
                "PSYNC" => Ok(Command::PSYNC),
                "WAIT" => {
                    let mut args = args.into_iter().skip(1);
                    let numreplicas = args
                        .next()
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => s.parse::<usize>().ok(),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'WAIT' command")
                        })?;
                    let timeout = args
                        .next()
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => s.parse::<u64>().ok(),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'WAIT' command")
                        })?;
                    Ok(Command::WAIT {
                        numreplicas,
                        timeout,
                    })
                }
                "CONFIG" => {
                    let subcmd = args
                        .get(1)
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.as_str()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'CONFIG' command")
                        })?;

                    if !subcmd.eq_ignore_ascii_case("GET") {
                        return Err(anyhow!("ERR unknown subcommand '{}'", subcmd));
                    }

                    let param = args
                        .get(2)
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'CONFIG GET' command")
                        })?;

                    Ok(Command::CONFIG(param))
                }
                "KEYS" => {
                    let pattern = args
                        .get(1)
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'KEYS' command")
                        })?;

                    Ok(Command::KEYS(pattern))
                }
                "SUBSCRIBE" => {
                    let channel = args
                        .get(1)
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'SUBSCRIBE' command")
                        })?;

                    Ok(Command::SUBSCRIBE(channel))
                }
                "PUBLISH" => {
                    let channel = args
                        .get(1)
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'PUBLISH' command")
                        })?;

                    let message = args
                        .get(2)
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'PUBLISH' command")
                        })?;

                    Ok(Command::PUBLISH(channel, message))
                }
                "UNSUBSCRIBE" => {
                    let channels: Vec<String> = args[1..]
                        .iter()
                        .filter_map(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .collect();

                    Ok(Command::UNSUBSCRIBE(channels))
                }
                "ACL" => {
                    let subcommand = args
                        .get(1)
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.to_ascii_uppercase()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'ACL' command")
                        })?;

                    let sub_args: Vec<String> = args[2..]
                        .iter()
                        .filter_map(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .collect();

                    Ok(Command::ACL(subcommand, sub_args))
                }
                "AUTH" => {
                    let username = args
                        .get(1)
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'AUTH' command")
                        })?;

                    let password = args
                        .get(2)
                        .and_then(|v| match v {
                            Value::Bulk(s) | Value::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            anyhow!("ERR wrong number of arguments for 'AUTH' command")
                        })?;

                    Ok(Command::AUTH(username, password))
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
