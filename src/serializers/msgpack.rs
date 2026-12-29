//! MessagePack serializer — the counterpart of `persistqueue.serializers.msgpack`.

use std::io::{BufRead, Write};

use serde::Serialize;

#[cfg(feature = "async")]
use super::read_length_prefixed_async;
use super::{read_length_prefixed, write_length_prefixed, DeserializeOwned, Serializer};
use crate::error::{boxed, Result};

/// MessagePack serializer with a 4-byte little-endian length prefix in
/// stream mode, byte-identical to the Python implementation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MsgPack;

impl Serializer for MsgPack {
    fn dumps<T: ?Sized + Serialize>(&self, value: &T) -> Result<Vec<u8>> {
        // Structs are encoded as maps (not positional arrays) so that a
        // Rust struct and a Python dict produce the same bytes — required
        // for the file queue's `info` file and for any shared struct item.
        rmp_serde::to_vec_named(value).map_err(|e| crate::error::Error::Serialize(boxed(e)))
    }

    fn loads<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T> {
        rmp_serde::from_slice(bytes).map_err(|e| crate::error::Error::Deserialize(boxed(e)))
    }

    fn write_frame<W: Write>(&self, body: &[u8], w: &mut W) -> std::io::Result<()> {
        write_length_prefixed(body, w)
    }

    fn read_frame<R: BufRead>(&self, r: &mut R) -> std::io::Result<Vec<u8>> {
        read_length_prefixed(r)
    }

    #[cfg(feature = "async")]
    async fn read_frame_async<R: tokio::io::AsyncBufRead + Unpin + Send>(
        &self,
        r: &mut R,
    ) -> std::io::Result<Vec<u8>> {
        read_length_prefixed_async(r).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_python_layout() {
        // msgpack.packb({"a": 1}, use_bin_type=True) == 81 a1 61 01
        let mut m = std::collections::BTreeMap::new();
        m.insert("a", 1);
        assert_eq!(MsgPack.dumps(&m).unwrap(), vec![0x81, 0xa1, b'a', 0x01]);

        let mut out = Vec::new();
        MsgPack.dump_to(&"hi", &mut out).unwrap();
        assert_eq!(out, vec![3, 0, 0, 0, 0xa2, b'h', b'i']);

        let mut cur = std::io::Cursor::new(&out);
        let s: String = MsgPack.load_from(&mut cur).unwrap();
        assert_eq!(s, "hi");
    }
}
