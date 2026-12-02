//! Wire format (spec section 2). Byte-for-byte what udp.py sends and accepts.
use std::net::{IpAddr, SocketAddr};

pub const HDR_SIZE: usize = 44;
pub const CTRL_FIXED: usize = 11;
pub const CTRL_MAGIC: &[u8; 4] = b"CTRL";

pub const OP_ACK: u8 = 0x01;
pub const OP_NACK: u8 = 0x02;
pub const OP_DONE: u8 = 0x03;
pub const OP_DEATH: u8 = 0x04;
pub const OP_FORBIDDEN: u8 = 0x05;
pub const OP_PING: u8 = 0x06;
pub const OP_PONG: u8 = 0x07;
pub const OP_MNCK: u8 = 0x08;
pub const OP_ADDRESSED: u8 = 0x80;

pub const MNCK_MAX_ENTRIES: usize = 32;
pub const MAX_MANIFEST_CHUNKS: u32 = 1 << 22;
pub const MAX_GSO_SEGS: usize = 64;
pub const MAX_UDP_PAYLOAD_V4: usize = 65507;
pub const MAX_UDP_PAYLOAD_V6: usize = 65527;

pub type Hash = [u8; 32];

/// "manifest" etc.: ASCII, padded with "01" to 16 bytes, doubled to 32.
pub const NACK_MANIFEST: Hash = *b"manifest01010101manifest01010101";
pub const NACK_NEED: Hash = *b"need manifest010need manifest010";
pub const NACK_FATAL: Hash = *b"ufixable issue01ufixable issue01";
pub const MANIFEST_MAGIC: Hash = NACK_MANIFEST;
pub const MANIFEST_MAGIC_UP: Hash = *b"MANIFEST01010101MANIFEST01010101";

pub fn is_manifest_magic(h: &[u8]) -> bool {
    h == MANIFEST_MAGIC || h == MANIFEST_MAGIC_UP
}

pub fn op_name(op: u8) -> &'static str {
    match op {
        OP_ACK => "ACK",
        OP_NACK => "NACK",
        OP_DONE => "DONE",
        OP_DEATH => "DEATH",
        OP_FORBIDDEN => "FORBIDDEN",
        OP_PING => "PING",
        OP_PONG => "PONG",
        OP_MNCK => "MNCK",
        _ => "?",
    }
}

/// crc32 over header[0..40] then the payload (zlib CRC-32, no padding bytes).
pub fn data_crc(hdr40: &[u8], data: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(hdr40);
    h.update(data);
    h.finalize()
}

/// Fill one slot (`buf.len()` = 44 + segment): header, crc, payload, zero tail.
pub fn pack_slot(buf: &mut [u8], ph: &[u8], block_id: u32, data: &[u8]) {
    buf[..32].copy_from_slice(ph);
    buf[32..36].copy_from_slice(&block_id.to_be_bytes());
    buf[36..40].copy_from_slice(&(data.len() as u32).to_be_bytes());
    let crc = data_crc(&buf[..40], data);
    buf[40..44].copy_from_slice(&crc.to_be_bytes());
    buf[44..44 + data.len()].copy_from_slice(data);
    buf[44 + data.len()..].fill(0);
}

/// A parsed data-frame header (already CRC-checked by `parse_data`).
pub struct DataHdr {
    pub hash: Hash,
    pub block_id: u32,
    pub data_len: usize,
}

pub enum DataErr {
    BadFrame, // shorter than the header
    BadLen,   // data_len > segment or beyond the datagram
    Crc,
}

pub fn parse_data(d: &[u8], seg: usize) -> Result<DataHdr, DataErr> {
    if d.len() < HDR_SIZE {
        return Err(DataErr::BadFrame);
    }
    let data_len = u32::from_be_bytes([d[36], d[37], d[38], d[39]]) as usize;
    if data_len > seg || HDR_SIZE + data_len > d.len() {
        return Err(DataErr::BadLen);
    }
    let crc = data_crc(&d[..40], &d[44..44 + data_len]);
    if crc != u32::from_be_bytes([d[40], d[41], d[42], d[43]]) {
        return Err(DataErr::Crc);
    }
    let mut hash = [0u8; 32];
    hash.copy_from_slice(&d[..32]);
    Ok(DataHdr { hash, block_id: u32::from_be_bytes([d[32], d[33], d[34], d[35]]), data_len })
}

pub fn pack_ctrl(op: u8, payload: &[u8], to: Option<&[u8]>) -> Vec<u8> {
    let mut op = op;
    let mut tail: Vec<u8> = Vec::new();
    if let Some(t) = to {
        assert!((3..=255).contains(&t.len()), "bad `to` length");
        op |= OP_ADDRESSED;
        tail.push(t.len() as u8);
        tail.extend_from_slice(t);
    }
    let mut body = Vec::with_capacity(11 + payload.len() + tail.len());
    body.extend_from_slice(CTRL_MAGIC);
    body.push(op);
    body.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    body.extend_from_slice(payload);
    body.extend_from_slice(&tail);
    let crc = crc32fast::hash(&body);
    body.extend_from_slice(&crc.to_be_bytes());
    body
}

pub struct Ctrl<'a> {
    pub op: u8,
    pub payload: &'a [u8],
    pub to: Option<&'a [u8]>,
}

/// None = not a valid control frame (a data frame whose hash starts with "CTRL" fails the CRC and falls through).
pub fn parse_ctrl(d: &[u8]) -> Option<Ctrl<'_>> {
    let n = d.len();
    if n < CTRL_FIXED || &d[..4] != CTRL_MAGIC {
        return None;
    }
    let mut op = d[4];
    let dl = u16::from_be_bytes([d[5], d[6]]) as usize;
    let end = 7 + dl;
    if end > n - 4 {
        return None;
    }
    let mut to = None;
    if op & OP_ADDRESSED != 0 {
        let tl = if end < n - 4 { d[end] as usize } else { 0 };
        if tl < 3 || end + 1 + tl != n - 4 {
            return None;
        }
        to = Some(&d[end + 1..end + 1 + tl]);
        op &= 0x7F;
    } else if n != CTRL_FIXED + dl {
        return None;
    }
    let crc = crc32fast::hash(&d[..n - 4]);
    if crc != u32::from_be_bytes([d[n - 4], d[n - 3], d[n - 2], d[n - 1]]) {
        return None;
    }
    Some(Ctrl { op, payload: &d[7..end], to })
}

/// 4 or 16 address bytes + u16 port. IPv4-mapped IPv6 becomes IPv4 (a zone is not part of a SocketAddr's bytes anyway).
pub fn addr_to_wire(a: &SocketAddr) -> Vec<u8> {
    let mut v = match a.ip() {
        IpAddr::V4(x) => x.octets().to_vec(),
        IpAddr::V6(x) => match x.to_ipv4_mapped() {
            Some(m) => m.octets().to_vec(),
            None => x.octets().to_vec(),
        },
    };
    v.extend_from_slice(&a.port().to_be_bytes());
    v
}

pub fn fmt_addr(a: &SocketAddr) -> String {
    match a.ip() {
        IpAddr::V6(_) => format!("[{}]:{}", a.ip(), a.port()),
        IpAddr::V4(_) => format!("{}:{}", a.ip(), a.port()),
    }
}

/// First `n` bytes as hex, with "..." when cut (debug output).
pub fn hex(b: &[u8], n: usize) -> String {
    let m = b.len().min(n);
    let mut s: String = b[..m].iter().map(|x| format!("{:02x}", x)).collect();
    if b.len() > n {
        s.push_str("...");
    }
    s
}
