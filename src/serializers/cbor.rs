//! CBOR serializer — the counterpart of `persistqueue.serializers.cbor2`.

use std::io::{BufRead, Write};

use serde::Serialize;

#[cfg(feature = "async")]
use super::read_length_prefixed_async;
use super::{read_length_prefixed, write_length_prefixed, DeserializeOwned, Serializer};
use crate::error::{boxed, Error, Result};

/// CBOR serializer with a 4-byte little-endian length prefix in stream mode,
/// byte-identical to the Python implementation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Cbor;

impl Serializer for Cbor {
    fn dumps<T: ?Sized + Serialize>(&self, value: &T) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        ciborium::into_writer(value, &mut out).map_err(|e| Error::Serialize(boxed(e)))?;
        Ok(out)
    }

    fn loads<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T> {
        ciborium::from_reader(bytes).map_err(|e| Error::Deserialize(boxed(e)))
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
    fn roundtrip_and_layout() {
        let mut m = std::collections::BTreeMap::new();
        m.insert("a", 1);
        // cbor2.dumps({"a": 1}) == a1 61 61 01
        assert_eq!(Cbor.dumps(&m).unwrap(), vec![0xa1, 0x61, 0x61, 0x01]);

        let mut out = Vec::new();
        Cbor.dump_to(&42u32, &mut out).unwrap();
        assert_eq!(out, vec![2, 0, 0, 0, 0x18, 42]);

        let mut cur = std::io::Cursor::new(&out);
        let v: u32 = Cbor.load_from(&mut cur).unwrap();
        assert_eq!(v, 42);
    }
}
