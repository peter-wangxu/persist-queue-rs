//! Bincode serializer — the Rust-native replacement for Python's `pickle`.
//!
//! bincode is compact and `serde`-native, which makes it the natural default
//! for a Rust process that never needs to share a queue with Python. Values
//! of any `serde` type round-trip losslessly, just like pickled objects.

use std::io::{BufRead, Write};

use serde::Serialize;

#[cfg(feature = "async")]
use super::read_length_prefixed_async;
use super::{read_length_prefixed, write_length_prefixed, DeserializeOwned, Serializer};
use crate::error::{boxed, Error, Result};

/// Bincode serializer with a 4-byte little-endian length prefix in stream
/// mode (bincode is not self-delimiting, so frames need an explicit length).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Bincode;

impl Serializer for Bincode {
    fn dumps<T: ?Sized + Serialize>(&self, value: &T) -> Result<Vec<u8>> {
        bincode::serde::encode_to_vec(value, bincode::config::standard())
            .map_err(|e| Error::Serialize(boxed(e)))
    }

    fn loads<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T> {
        bincode::serde::decode_from_slice(bytes, bincode::config::standard())
            .map(|(v, _)| v)
            .map_err(|e| Error::Deserialize(boxed(e)))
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
    use serde::Deserialize;

    #[test]
    fn roundtrip_struct_and_str() {
        #[derive(Serialize, Deserialize, PartialEq, Debug)]
        struct P {
            a: u32,
            b: String,
        }
        let p = P {
            a: 7,
            b: "x".into(),
        };
        let bytes = Bincode.dumps(&p).unwrap();
        assert_eq!(Bincode.loads::<P>(&bytes).unwrap(), p);

        let mut out = Vec::new();
        Bincode.dump_to(&p, &mut out).unwrap();
        Bincode.dump_to("s", &mut out).unwrap();
        let mut cur = std::io::Cursor::new(&out);
        assert_eq!(Bincode.load_from::<_, P>(&mut cur).unwrap(), p);
        assert_eq!(Bincode.load_from::<_, String>(&mut cur).unwrap(), "s");
    }
}
