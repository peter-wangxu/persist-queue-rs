//! Pluggable serialization for queue items.
//!
//! Mirrors `persistqueue.serializers`: every serializer offers a
//! "whole value" codec (`dumps`/`loads`) used by the SQLite-backed queues
//! and a *framed* stream codec (`dump_to`/`load_from`) used by the
//! file-backed [`Queue`](crate::Queue), which stores many values per chunk
//! file.
//!
//! The frame layouts are byte-compatible with the Python library so that a
//! Rust process and a Python process can share the same queue directory or
//! SQLite database:
//!
//! | Rust serializer | Python equivalent | Stream framing            |
//! |------------------|-------------------|---------------------------|
//! | [`Json`]         | `serializers.json`   | one JSON document per line (NDJSON) |
//! | [`MsgPack`]      | `serializers.msgpack` | `u32` little-endian length prefix + MessagePack body |
//! | [`Cbor`]         | `serializers.cbor2`  | `u32` little-endian length prefix + CBOR body |
//! | [`Bincode`]      | `serializers.pickle` (default) | `u32` little-endian length prefix + bincode body |
//!
//! `pickle` has no Rust counterpart (it is Python-object specific); [`Bincode`]
//! takes its place as the compact binary default.
//!
//! Unlike Python, where `UniqueQ` asks the serializer to `sort_keys` so that
//! equal dictionaries produce equal bytes, Rust serialization is deterministic
//! by construction as long as you use ordered maps (`BTreeMap`) or plain
//! structs, which is what the `UNIQUE(data)` constraint relies on.

use std::io::{BufRead, Read, Write};

use serde::{Deserialize, Serialize};

use crate::error::{eof_as_corrupted, Result};

#[cfg(feature = "async")]
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};

#[cfg(feature = "bincode")]
mod bincode;
#[cfg(feature = "cbor")]
mod cbor;
mod json;
#[cfg(feature = "msgpack")]
mod msgpack;

#[cfg(feature = "bincode")]
pub use bincode::Bincode;
#[cfg(feature = "cbor")]
pub use cbor::Cbor;
pub use json::Json;
#[cfg(feature = "msgpack")]
pub use msgpack::MsgPack;

/// Default serializer, the Rust counterpart of `persistqueue.serializers.pickle`.
///
/// This is [`Bincode`] when the `bincode` feature is on, and [`Json`]
/// otherwise (e.g. `--no-default-features --features json`).
#[cfg(feature = "bincode")]
pub type DefaultSerializer = Bincode;
/// Default serializer when the `bincode` feature is off.
#[cfg(not(feature = "bincode"))]
pub type DefaultSerializer = Json;

/// Serialization contract for queue items.
///
/// Items are generic: anything that implements `serde::Serialize` can be put,
/// and the *caller* decides what to deserialize into on `get`
/// (`let s: String = q.get()?`), exactly like `pickle` lets Python store
/// heterogeneous objects in one queue.
pub trait Serializer: Send + Sync + 'static {
    /// Serialize `value` into a self-contained byte vector (SQL `data` blob).
    fn dumps<T: ?Sized + Serialize>(&self, value: &T) -> Result<Vec<u8>>;

    /// Deserialize a value produced by [`Serializer::dumps`].
    fn loads<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T>;

    /// Append one framed `body` to a chunk stream.
    fn write_frame<W: Write>(&self, body: &[u8], w: &mut W) -> std::io::Result<()>;

    /// Read one framed body from a chunk stream.
    fn read_frame<R: BufRead>(&self, r: &mut R) -> std::io::Result<Vec<u8>>;

    /// Async counterpart of [`Serializer::read_frame`].
    #[cfg(feature = "async")]
    #[allow(async_fn_in_trait)]
    async fn read_frame_async<R: AsyncBufRead + Unpin + Send>(
        &self,
        r: &mut R,
    ) -> std::io::Result<Vec<u8>>;

    /// Serialize `value` and append it to `w` (Python `serializer.dump(value, fp)`).
    fn dump_to<W: Write, T: ?Sized + Serialize>(&self, value: &T, w: &mut W) -> Result<()> {
        let body = self.dumps(value)?;
        self.write_frame(&body, w)?;
        Ok(())
    }

    /// Read one value from `r` (Python `serializer.load(fp)`).
    fn load_from<R: BufRead, T: DeserializeOwned>(&self, r: &mut R) -> Result<T> {
        let body = self.read_frame(r).map_err(eof_as_corrupted)?;
        self.loads(&body)
    }
}

/// Convenience alias for `T: for<'de> Deserialize<'de>`.
pub trait DeserializeOwned: for<'de> Deserialize<'de> {}
impl<T: for<'de> Deserialize<'de>> DeserializeOwned for T {}

/// Write a 4-byte little-endian `u32` length prefix followed by `body`.
/// This is the framing used by Python's `msgpack` and `cbor2` serializers.
pub fn write_length_prefixed<W: Write>(body: &[u8], w: &mut W) -> std::io::Result<()> {
    let len = body.len() as u32;
    w.write_all(&len.to_le_bytes())?;
    w.write_all(body)
}

/// Read a 4-byte little-endian length prefix and its body.
pub fn read_length_prefixed<R: Read>(r: &mut R) -> std::io::Result<Vec<u8>> {
    let mut prefix = [0u8; 4];
    r.read_exact(&mut prefix)?;
    let len = u32::from_le_bytes(prefix) as usize;
    let mut body = vec![0u8; len];
    r.read_exact(&mut body)?;
    Ok(body)
}

/// Async counterpart of [`read_length_prefixed`].
#[cfg(feature = "async")]
pub async fn read_length_prefixed_async<R: AsyncBufRead + Unpin>(
    r: &mut R,
) -> std::io::Result<Vec<u8>> {
    let mut prefix = [0u8; 4];
    r.read_exact(&mut prefix).await?;
    let len = u32::from_le_bytes(prefix) as usize;
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await?;
    Ok(body)
}

/// Read one newline-terminated line (without the trailing `\n`) from `r`.
pub fn read_line<R: BufRead>(r: &mut R) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    let n = r.read_until(b'\n', &mut buf)?;
    if n == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "eof",
        ));
    }
    if buf.last() == Some(&b'\n') {
        buf.pop();
    }
    Ok(buf)
}

/// Async counterpart of [`read_line`].
#[cfg(feature = "async")]
pub async fn read_line_async<R: AsyncBufRead + Unpin>(r: &mut R) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    let n = r.read_until(b'\n', &mut buf).await?;
    if n == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "eof",
        ));
    }
    if buf.last() == Some(&b'\n') {
        buf.pop();
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn length_prefix_roundtrip() {
        let mut buf = Vec::new();
        write_length_prefixed(b"hello", &mut buf).unwrap();
        write_length_prefixed(b"", &mut buf).unwrap();
        assert_eq!(&buf[..5], &[5, 0, 0, 0, b'h']);
        let mut cur = std::io::Cursor::new(&buf);
        assert_eq!(read_length_prefixed(&mut cur).unwrap(), b"hello");
        assert_eq!(read_length_prefixed(&mut cur).unwrap(), b"");
        assert!(read_length_prefixed(&mut cur).is_err());
    }

    #[test]
    fn line_roundtrip() {
        let mut buf = Vec::new();
        buf.extend_from_slice(b"a\n\nbcd\n");
        let mut cur = std::io::Cursor::new(&buf);
        assert_eq!(read_line(&mut cur).unwrap(), b"a");
        assert_eq!(read_line(&mut cur).unwrap(), b"");
        assert_eq!(read_line(&mut cur).unwrap(), b"bcd");
        assert!(read_line(&mut cur).is_err());
    }
}
