//! Minimal, bounded msgpack decoder: just enough for a manifest, which arrives from an untrusted peer.
//! Same limits as udp.py's `parse_manifest_bytes`: every declared length must fit in the input, maps <= 4096 entries,
//! no ext types, nothing after the value.

#[derive(Debug, Clone)]
pub enum Value {
    Nil,
    Bool(bool),
    Int(i128),
    Float(f64),
    Str(String),
    Bin(Vec<u8>),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
}

impl Value {
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Map(m) => m.iter().find(|(k, _)| matches!(k, Value::Str(s) if s == key)).map(|(_, v)| v),
            _ => None,
        }
    }
    pub fn as_int(&self) -> Option<i128> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bin(b) => Some(b),
            Value::Str(s) => Some(s.as_bytes()),
            _ => None,
        }
    }
    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Value::Array(a) => Some(a),
            _ => None,
        }
    }
}

struct Cur<'a> {
    d: &'a [u8],
    p: usize,
}

impl<'a> Cur<'a> {
    fn remaining(&self) -> usize {
        self.d.len() - self.p
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if n > self.remaining() {
            return Err("truncated msgpack".into());
        }
        let s = &self.d[self.p..self.p + n];
        self.p += n;
        Ok(s)
    }
    fn be(&mut self, n: usize) -> Result<u64, String> {
        Ok(self.take(n)?.iter().fold(0u64, |a, b| (a << 8) | *b as u64))
    }
}

fn value(c: &mut Cur, depth: usize) -> Result<Value, String> {
    if depth > 32 {
        return Err("msgpack nesting too deep".into());
    }
    let b = c.take(1)?[0];
    Ok(match b {
        0x00..=0x7f => Value::Int(b as i128),
        0x80..=0x8f => map(c, (b & 0x0f) as usize, depth)?,
        0x90..=0x9f => array(c, (b & 0x0f) as usize, depth)?,
        0xa0..=0xbf => string(c, (b & 0x1f) as usize)?,
        0xc0 => Value::Nil,
        0xc2 => Value::Bool(false),
        0xc3 => Value::Bool(true),
        0xc4 => { let n = c.be(1)? as usize; Value::Bin(c.take(n)?.to_vec()) }
        0xc5 => { let n = c.be(2)? as usize; Value::Bin(c.take(n)?.to_vec()) }
        0xc6 => { let n = c.be(4)? as usize; Value::Bin(c.take(n)?.to_vec()) }
        0xc7..=0xc9 | 0xd4..=0xd8 => return Err("msgpack ext types are not allowed".into()),
        0xca => Value::Float(f32::from_bits(c.be(4)? as u32) as f64),
        0xcb => Value::Float(f64::from_bits(c.be(8)?)),
        0xcc => Value::Int(c.be(1)? as i128),
        0xcd => Value::Int(c.be(2)? as i128),
        0xce => Value::Int(c.be(4)? as i128),
        0xcf => Value::Int(c.be(8)? as i128),
        0xd0 => Value::Int(c.be(1)? as u8 as i8 as i128),
        0xd1 => Value::Int(c.be(2)? as u16 as i16 as i128),
        0xd2 => Value::Int(c.be(4)? as u32 as i32 as i128),
        0xd3 => Value::Int(c.be(8)? as i64 as i128),
        0xd9 => { let n = c.be(1)? as usize; string(c, n)? }
        0xda => { let n = c.be(2)? as usize; string(c, n)? }
        0xdb => { let n = c.be(4)? as usize; string(c, n)? }
        0xdc => { let n = c.be(2)? as usize; array(c, n, depth)? }
        0xdd => { let n = c.be(4)? as usize; array(c, n, depth)? }
        0xde => { let n = c.be(2)? as usize; map(c, n, depth)? }
        0xdf => { let n = c.be(4)? as usize; map(c, n, depth)? }
        0xe0..=0xff => Value::Int((b as i8) as i128),
        _ => return Err("invalid msgpack byte 0xc1".into()),
    })
}

fn string(c: &mut Cur, n: usize) -> Result<Value, String> {
    let raw = c.take(n)?;
    String::from_utf8(raw.to_vec()).map(Value::Str).map_err(|_| "msgpack string is not UTF-8".to_string())
}

fn array(c: &mut Cur, n: usize, depth: usize) -> Result<Value, String> {
    if n > c.remaining() {
        return Err("msgpack array longer than the input".into());
    }
    let mut v = Vec::with_capacity(n);
    for _ in 0..n {
        v.push(value(c, depth + 1)?);
    }
    Ok(Value::Array(v))
}

fn map(c: &mut Cur, n: usize, depth: usize) -> Result<Value, String> {
    if n > 4096 || n * 2 > c.remaining() {
        return Err("msgpack map too large".into());
    }
    let mut v = Vec::with_capacity(n);
    for _ in 0..n {
        let k = value(c, depth + 1)?;
        let x = value(c, depth + 1)?;
        v.push((k, x));
    }
    Ok(Value::Map(v))
}

pub fn decode(data: &[u8]) -> Result<Value, String> {
    let mut c = Cur { d: data, p: 0 };
    let v = value(&mut c, 0)?;
    if c.remaining() != 0 {
        return Err("extra bytes after the msgpack value".into());
    }
    Ok(v)
}
