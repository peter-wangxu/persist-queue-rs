//! Newline-delimited JSON serializer — the counterpart of
//! `persistqueue.serializers.json`.

use std::io::{BufRead, Write};

use serde::Serialize;
use serde_json::ser::Formatter;

#[cfg(feature = "async")]
use super::read_line_async;
use super::{read_line, DeserializeOwned, Serializer};
use crate::error::{boxed, Result};

/// JSON serializer. Stream framing is one document per line, exactly like
/// the Python implementation (`json.dumps(value) + b"\n"`).
///
/// The byte layout matches Python's `json.dumps` defaults: item and key
/// separators are `", "` and `": "`, and non-ASCII characters are escaped
/// as `\uXXXX` (`ensure_ascii=True`). A queue written by this serializer
/// can therefore be read by Python and vice versa.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Json;

/// `serde_json` formatter that emits Python's `json.dumps` separators.
struct PythonFormatter;

impl Formatter for PythonFormatter {
    fn begin_array_value<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> std::io::Result<()> {
        if first {
            Ok(())
        } else {
            writer.write_all(b", ")
        }
    }

    fn begin_object_key<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> std::io::Result<()> {
        if first {
            Ok(())
        } else {
            writer.write_all(b", ")
        }
    }

    fn begin_object_value<W: ?Sized + Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        writer.write_all(b": ")
    }

    // Python's default `ensure_ascii=True` escapes every non-ASCII code
    // point as `\uXXXX`; surrogate pairs are emitted for astral characters.
    fn write_string_fragment<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> std::io::Result<()> {
        let mut buf = String::with_capacity(fragment.len());
        for c in fragment.chars() {
            if c.is_ascii() {
                buf.push(c);
            } else {
                let escape = match c {
                    '\u{2028}' => "\\u2028",
                    '\u{2029}' => "\\u2029",
                    _ => "",
                };
                if !escape.is_empty() {
                    buf.push_str(escape);
                } else {
                    let code = c as u32;
                    if code <= 0xFFFF {
                        buf.push_str(&format!("\\u{:04x}", code));
                    } else {
                        let code = code - 0x10000;
                        buf.push_str(&format!(
                            "\\u{:04x}\\u{:04x}",
                            0xD800 + (code >> 10),
                            0xDC00 + (code & 0x3FF)
                        ));
                    }
                }
            }
        }
        writer.write_all(buf.as_bytes())
    }
}

impl Serializer for Json {
    fn dumps<T: ?Sized + Serialize>(&self, value: &T) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        let mut ser = serde_json::Serializer::with_formatter(&mut buf, PythonFormatter);
        value
            .serialize(&mut ser)
            .map_err(|e| crate::error::Error::Serialize(boxed(e)))?;
        Ok(buf)
    }

    fn loads<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T> {
        serde_json::from_slice(bytes).map_err(|e| crate::error::Error::Deserialize(boxed(e)))
    }

    fn write_frame<W: Write>(&self, body: &[u8], w: &mut W) -> std::io::Result<()> {
        w.write_all(body)?;
        w.write_all(b"\n")
    }

    fn read_frame<R: BufRead>(&self, r: &mut R) -> std::io::Result<Vec<u8>> {
        read_line(r)
    }

    #[cfg(feature = "async")]
    async fn read_frame_async<R: tokio::io::AsyncBufRead + Unpin + Send>(
        &self,
        r: &mut R,
    ) -> std::io::Result<Vec<u8>> {
        read_line_async(r).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn matches_python_ndjson_layout() {
        let mut v = BTreeMap::new();
        v.insert("a", 1);
        let s = Json.dumps(&v).unwrap();
        assert_eq!(s, br#"{"a": 1}"#);

        let mut out = Vec::new();
        Json.dump_to(&v, &mut out).unwrap();
        Json.dump_to(&"x", &mut out).unwrap();
        assert_eq!(out, b"{\"a\": 1}\n\"x\"\n");

        let mut cur = std::io::Cursor::new(&out);
        let m: BTreeMap<String, i32> = Json.load_from(&mut cur).unwrap();
        assert_eq!(m["a"], 1);
        let x: String = Json.load_from(&mut cur).unwrap();
        assert_eq!(x, "x");
    }

    #[test]
    fn matches_python_dumps_defaults() {
        // json.dumps({"chunksize": 100, "size": 2, "tail": [0, 0, 0], "head": [0, 2, 8]})
        // serde_json::Value sorts object keys, so compare against the sorted form.
        let v =
            serde_json::json!({"chunksize": 100, "size": 2, "tail": [0, 0, 0], "head": [0, 2, 8]});
        assert_eq!(
            Json.dumps(&v).unwrap(),
            br#"{"chunksize": 100, "head": [0, 2, 8], "size": 2, "tail": [0, 0, 0]}"#
        );
        // A struct keeps field order, like a Python dict literal.
        #[derive(Serialize)]
        struct Info {
            chunksize: u64,
            size: u64,
            tail: [u64; 3],
            head: [u64; 3],
        }
        let info = Info {
            chunksize: 100,
            size: 2,
            tail: [0, 0, 0],
            head: [0, 2, 8],
        };
        assert_eq!(
            Json.dumps(&info).unwrap(),
            br#"{"chunksize": 100, "size": 2, "tail": [0, 0, 0], "head": [0, 2, 8]}"#
        );
        // ensure_ascii=True
        assert_eq!(Json.dumps(&"é").unwrap(), br#""\u00e9""#);
        assert_eq!(Json.dumps(&"日本").unwrap(), br#""\u65e5\u672c""#);
        assert_eq!(Json.dumps(&"𝄞").unwrap(), br#""\ud834\udd1e""#);
    }
}
