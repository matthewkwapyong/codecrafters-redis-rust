use bytes::Bytes;
use dashmap::DashMap;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub fn load_rdb(dir: &str, filename: &str, store: &DashMap<Bytes, Bytes>) {
    if dir.is_empty() || filename.is_empty() {
        return;
    }

    let path = Path::new(dir).join(filename);
    let Ok(data) = std::fs::read(path) else {
        return; // File doesn't exist yet -> treat DB as empty
    };

    if data.len() < 9 || &data[0..5] != b"REDIS" {
        return;
    }

    let mut pos = 9; // Skip "REDIS0011"
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64;

    while pos < data.len() {
        match data[pos] {
            0xFF => break, // EOF
            0xFA => {
                // Metadata subsection: name + value (both string-encoded)
                pos += 1;
                if read_string(&data, &mut pos).is_none() || read_string(&data, &mut pos).is_none()
                {
                    break;
                }
            }
            0xFE => {
                // Database selector: index (size-encoded)
                pos += 1;
                if read_length(&data, &mut pos).is_none() {
                    break;
                }
            }
            0xFB => {
                // Hash table sizes: total keys + expires (both size-encoded)
                pos += 1;
                if read_length(&data, &mut pos).is_none() || read_length(&data, &mut pos).is_none()
                {
                    break;
                }
            }
            opcode => {
                let mut expire_ms: Option<u64> = None;

                let value_type = match opcode {
                    0xFC => {
                        pos += 1;
                        if pos + 8 > data.len() {
                            break;
                        }
                        let ts = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
                        pos += 8;
                        expire_ms = Some(ts);
                        if pos >= data.len() {
                            break;
                        }
                        let t = data[pos];
                        pos += 1;
                        t
                    }
                    0xFD => {
                        pos += 1;
                        if pos + 4 > data.len() {
                            break;
                        }
                        let ts = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as u64;
                        pos += 4;
                        expire_ms = Some(ts * 1000);
                        if pos >= data.len() {
                            break;
                        }
                        let t = data[pos];
                        pos += 1;
                        t
                    }
                    t => {
                        pos += 1;
                        t
                    }
                };

                if value_type != 0 {
                    // Only string values are needed for these stages
                    break;
                }

                let Some(key) = read_string(&data, &mut pos) else {
                    break;
                };
                let Some(val) = read_string(&data, &mut pos) else {
                    break;
                };

                // Skip already-expired keys
                if let Some(exp) = expire_ms {
                    if exp <= now_ms {
                        continue;
                    }
                }

                store.insert(Bytes::from(key), Bytes::from(val));
            }
        }
    }
}

/// Reads a length-encoded value, returning Ok(len) or Err(special_encoding_type) for 0b11.
fn read_length(data: &[u8], pos: &mut usize) -> Option<Result<usize, u8>> {
    let first = *data.get(*pos)?;
    *pos += 1;

    match first >> 6 {
        0b00 => Some(Ok((first & 0x3F) as usize)),
        0b01 => {
            let second = *data.get(*pos)?;
            *pos += 1;
            let len = (((first & 0x3F) as usize) << 8) | (second as usize);
            Some(Ok(len))
        }
        0b10 => {
            if *pos + 4 > data.len() {
                return None;
            }
            let len = u32::from_be_bytes(data[*pos..*pos + 4].try_into().ok()?) as usize;
            *pos += 4;
            Some(Ok(len))
        }
        0b11 => Some(Err(first & 0x3F)),
        _ => unreachable!(),
    }
}

fn read_string(data: &[u8], pos: &mut usize) -> Option<Vec<u8>> {
    match read_length(data, pos)? {
        Ok(len) => {
            if *pos + len > data.len() {
                return None;
            }
            let s = data[*pos..*pos + len].to_vec();
            *pos += len;
            Some(s)
        }
        Err(0) => {
            // 8-bit integer
            let n = *data.get(*pos)? as i8;
            *pos += 1;
            Some(n.to_string().into_bytes())
        }
        Err(1) => {
            // 16-bit integer (little-endian)
            if *pos + 2 > data.len() {
                return None;
            }
            let n = i16::from_le_bytes(data[*pos..*pos + 2].try_into().ok()?);
            *pos += 2;
            Some(n.to_string().into_bytes())
        }
        Err(2) => {
            // 32-bit integer (little-endian)
            if *pos + 4 > data.len() {
                return None;
            }
            let n = i32::from_le_bytes(data[*pos..*pos + 4].try_into().ok()?);
            *pos += 4;
            Some(n.to_string().into_bytes())
        }
        _ => None, // LZF compression not used in this challenge
    }
}