//! Protocol-level peer used by the publication acceptance cases.
//!
//! Speaks the client half of the BitTorrent handshake and wire protocol: it
//! connects, announces interest, waits for the daemon's bitfield, and requests
//! the pieces the daemon declares. A pull therefore proves the daemon served a
//! foreign client, not another libtorrent instance, and the declared set is
//! exactly what the daemon told the swarm it has.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

const HANDSHAKE_LEN: usize = 68;
/// Block size every real client requests.
const BLOCK_LEN: usize = 16 * 1024;
const BITFIELD_ID: u8 = 5;
const REQUEST_ID: u8 = 6;
const PIECE_ID: u8 = 7;
const CHOKE_ID: u8 = 0;
const UNCHOKE_ID: u8 = 1;

/// Connect, request every declared piece, and return the assembled bytes.
/// Requires the peer to declare and serve the whole torrent.
pub fn pull_all(
    port: u16,
    info_hash: [u8; 20],
    total_len: usize,
    piece_len: usize,
    deadline: Instant,
) -> Result<Vec<u8>, String> {
    exchange(port, info_hash, total_len, piece_len, deadline, true).map(|(_declared, data)| data)
}

/// Connect, request only the pieces the peer declares, and return those
/// indices with the assembled bytes. A peer that serves a partial cache
/// must declare exactly that subset.
pub fn pull_declared(
    port: u16,
    info_hash: [u8; 20],
    total_len: usize,
    piece_len: usize,
    deadline: Instant,
) -> Result<(Vec<usize>, Vec<u8>), String> {
    exchange(port, info_hash, total_len, piece_len, deadline, false)
}

fn exchange(
    port: u16,
    info_hash: [u8; 20],
    total_len: usize,
    piece_len: usize,
    deadline: Instant,
    require_all: bool,
) -> Result<(Vec<usize>, Vec<u8>), String> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
        .map_err(|e| format!("connect {}: {}", addr, e))?;

    let mut handshake = Vec::with_capacity(HANDSHAKE_LEN);
    handshake.push(19u8);
    handshake.extend_from_slice(b"BitTorrent protocol");
    handshake.extend_from_slice(&[0u8; 8]);
    handshake.extend_from_slice(&info_hash);
    handshake.extend_from_slice(b"-TF0001-000000000001");
    stream
        .write_all(&handshake)
        .map_err(|e| format!("handshake write: {}", e))?;

    let mut reply = [0u8; HANDSHAKE_LEN];
    recv_exact(&mut stream, &mut reply, deadline)
        .map_err(|e| format!("peer did not answer the handshake: {}", e))?;
    if reply[28..48] != info_hash {
        return Err("handshake reply carries a different info hash".to_string());
    }

    stream
        .write_all(&[0, 0, 0, 1, 2])
        .map_err(|e| format!("interested write: {}", e))?;

    let num_pieces = total_len.div_ceil(piece_len);
    let mut data = vec![0u8; total_len];
    let mut received = vec![0usize; num_pieces];
    let mut bitfield: Option<Vec<u8>> = None;
    let mut unchoked = false;
    let mut requested = false;
    let mut messages = 0usize;

    // A piece is complete only when every one of its blocks arrived:
    // `received` counts bytes, so a single block of a multi-block piece
    // must not end the exchange. `require_all` pins the whole torrent;
    // otherwise the declared subset is the whole contract.
    let complete = |declared: &[usize], received: &[usize]| -> bool {
        if require_all {
            received
                .iter()
                .enumerate()
                .all(|(index, filled)| *filled >= piece_size(index, piece_len, total_len))
        } else {
            !declared.is_empty()
                && declared
                    .iter()
                    .all(|&index| received[index] >= piece_size(index, piece_len, total_len))
        }
    };
    let mut declared_pieces: Vec<usize> = Vec::new();

    while !(requested && complete(&declared_pieces, &received)) {
        let mut header = [0u8; 4];
        recv_exact(&mut stream, &mut header, deadline)
            .map_err(|e| format!("{} after {} messages: {}", e, messages, progress(&received)))?;
        let len = u32::from_be_bytes(header) as usize;
        if len == 0 {
            continue; // keep-alive
        }
        let mut body = vec![0u8; len];
        recv_exact(&mut stream, &mut body, deadline)
            .map_err(|e| format!("{} mid-message: {}", e, progress(&received)))?;
        messages += 1;
        match body[0] {
            BITFIELD_ID => bitfield = Some(body[1..].to_vec()),
            UNCHOKE_ID => unchoked = true,
            CHOKE_ID => unchoked = false,
            PIECE_ID if body.len() >= 9 => {
                let index = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
                let begin = u32::from_be_bytes([body[5], body[6], body[7], body[8]]) as usize;
                let payload = &body[9..];
                let offset = index * piece_len + begin;
                let end = offset + payload.len();
                if index >= num_pieces || end > total_len {
                    return Err(format!(
                        "peer sent an out-of-range block piece={} begin={} len={}",
                        index,
                        begin,
                        payload.len()
                    ));
                }
                data[offset..end].copy_from_slice(payload);
                received[index] += payload.len();
            }
            _ => {}
        }

        // A seeder that is still hashing its cache unchokes before it can
        // declare a bitfield; keep waiting for the bitfield instead of
        // treating the order as a protocol error.
        if unchoked && !requested {
            if let Some(declared) = bitfield.as_deref() {
                declared_pieces = declared_indices(declared, num_pieces);
                request_all(&mut stream, declared, piece_len, total_len)?;
                requested = true;
            }
        }
    }

    Ok((declared_pieces, data))
}

fn progress(received: &[usize]) -> String {
    let done = received.iter().filter(|filled| **filled > 0).count();
    format!("{}/{} pieces", done, received.len())
}

fn piece_size(index: usize, piece_len: usize, total_len: usize) -> usize {
    let start = index * piece_len;
    (total_len - start).min(piece_len)
}

/// Whether `bitfield` declares `index`.
fn declares(bitfield: &[u8], index: usize) -> bool {
    bitfield
        .get(index / 8)
        .map(|byte| byte & (0x80 >> (index % 8)) != 0)
        .unwrap_or(false)
}

/// The piece indices `bitfield` declares.
fn declared_indices(bitfield: &[u8], num_pieces: usize) -> Vec<usize> {
    (0..num_pieces)
        .filter(|&index| declares(bitfield, index))
        .collect()
}

fn request_all(
    stream: &mut TcpStream,
    bitfield: &[u8],
    piece_len: usize,
    total_len: usize,
) -> Result<(), String> {
    let num_pieces = total_len.div_ceil(piece_len);
    for index in 0..num_pieces {
        if !declares(bitfield, index) {
            continue;
        }
        let size = piece_size(index, piece_len, total_len);
        let mut begin = 0usize;
        while begin < size {
            let len = BLOCK_LEN.min(size - begin);
            let mut request = Vec::with_capacity(13);
            request.extend_from_slice(&13u32.to_be_bytes());
            request.push(REQUEST_ID);
            request.extend_from_slice(&(index as u32).to_be_bytes());
            request.extend_from_slice(&(begin as u32).to_be_bytes());
            request.extend_from_slice(&(len as u32).to_be_bytes());
            stream
                .write_all(&request)
                .map_err(|e| format!("request piece {} begin {}: {}", index, begin, e))?;
            begin += len;
        }
    }
    Ok(())
}

fn recv_exact(stream: &mut TcpStream, buf: &mut [u8], deadline: Instant) -> Result<(), String> {
    let mut filled = 0;
    while filled < buf.len() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("timed out".to_string());
        }
        stream
            .set_read_timeout(Some(remaining))
            .map_err(|e| format!("set_read_timeout: {}", e))?;
        match stream.read(&mut buf[filled..]) {
            Ok(0) => {
                return Err(format!(
                    "peer closed the connection after {} of {} bytes",
                    filled,
                    buf.len()
                ))
            }
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                if Instant::now() >= deadline {
                    return Err("timed out".to_string());
                }
                continue;
            }
            Err(e) => return Err(format!("read: {}", e)),
        }
    }
    Ok(())
}

/// Connect and complete the BitTorrent handshake.
fn connect(port: u16, info_hash: [u8; 20], deadline: Instant) -> Result<TcpStream, String> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
        .map_err(|e| format!("connect {}: {}", addr, e))?;
    let mut handshake = Vec::with_capacity(HANDSHAKE_LEN);
    handshake.push(19u8);
    handshake.extend_from_slice(b"BitTorrent protocol");
    handshake.extend_from_slice(&[0u8; 8]);
    handshake.extend_from_slice(&info_hash);
    handshake.extend_from_slice(b"-TF0001-000000000001");
    stream
        .write_all(&handshake)
        .map_err(|e| format!("handshake write: {}", e))?;
    let mut reply = [0u8; HANDSHAKE_LEN];
    recv_exact(&mut stream, &mut reply, deadline)
        .map_err(|e| format!("peer did not answer the handshake: {}", e))?;
    if reply[28..48] != info_hash {
        return Err("handshake reply carries a different info hash".to_string());
    }
    Ok(stream)
}

/// The piece indices the daemon declares, without requesting any data.
///
/// Witnesses the announcement side of the completion contract: a piece that is
/// not published must never appear here.
pub fn declared(
    port: u16,
    info_hash: [u8; 20],
    total_len: usize,
    piece_len: usize,
    deadline: Instant,
) -> Result<Vec<usize>, String> {
    let mut stream = connect(port, info_hash, deadline)?;
    stream
        .write_all(&[0, 0, 0, 1, 2])
        .map_err(|e| format!("interested write: {}", e))?;
    let num_pieces = total_len.div_ceil(piece_len);
    loop {
        let mut header = [0u8; 4];
        recv_exact(&mut stream, &mut header, deadline)?;
        let len = u32::from_be_bytes(header) as usize;
        if len == 0 {
            continue;
        }
        let mut body = vec![0u8; len];
        recv_exact(&mut stream, &mut body, deadline)?;
        if body[0] == BITFIELD_ID {
            return Ok(declared_indices(&body[1..], num_pieces));
        }
    }
}

/// Request one piece even though the daemon may not declare it.
///
/// `Ok(None)` when the peer sends nothing before `deadline` — the compliant
/// answer for a piece it has not published.
pub fn request_piece(
    port: u16,
    info_hash: [u8; 20],
    total_len: usize,
    piece_len: usize,
    index: usize,
    deadline: Instant,
) -> Result<Option<Vec<u8>>, String> {
    let mut stream = connect(port, info_hash, deadline)?;
    stream
        .write_all(&[0, 0, 0, 1, 2])
        .map_err(|e| format!("interested write: {}", e))?;
    let size = piece_size(index, piece_len, total_len);
    let mut begin = 0usize;
    while begin < size {
        let len = BLOCK_LEN.min(size - begin);
        let mut request = Vec::with_capacity(13);
        request.extend_from_slice(&13u32.to_be_bytes());
        request.push(REQUEST_ID);
        request.extend_from_slice(&(index as u32).to_be_bytes());
        request.extend_from_slice(&(begin as u32).to_be_bytes());
        request.extend_from_slice(&(len as u32).to_be_bytes());
        stream
            .write_all(&request)
            .map_err(|e| format!("request piece {} begin {}: {}", index, begin, e))?;
        begin += len;
    }
    let mut data = vec![0u8; size];
    let mut filled = 0usize;
    while filled < size {
        let mut header = [0u8; 4];
        match recv_exact(&mut stream, &mut header, deadline) {
            Ok(()) => {}
            Err(e) if e == "timed out" => return Ok(None),
            Err(e) => return Err(e),
        }
        let len = u32::from_be_bytes(header) as usize;
        if len == 0 {
            continue;
        }
        let mut body = vec![0u8; len];
        match recv_exact(&mut stream, &mut body, deadline) {
            Ok(()) => {}
            Err(e) if e == "timed out" => return Ok(None),
            Err(e) => return Err(e),
        }
        if body[0] != PIECE_ID || body.len() < 9 {
            continue;
        }
        let got_index = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
        if got_index != index {
            continue;
        }
        let begin = u32::from_be_bytes([body[5], body[6], body[7], body[8]]) as usize;
        let payload = &body[9..];
        let end = begin + payload.len();
        if end > size {
            return Err(format!("piece {} block out of range", index));
        }
        data[begin..end].copy_from_slice(payload);
        filled += payload.len();
    }
    Ok(Some(data))
}
