//! MessagePack encoding through Serde.
//!
//! [`MsgPackCodec`] encodes structs as positional arrays, which is compact but
//! incompatible with `#[serde(skip_serializing_if = "...")]`. Use
//! [`MsgPackNamedCodec`] (or [`MsgPackCodec::named`]) when structs skip optional
//! fields during serialization.
//!
//! Decoding returns the first value and accepts trailing bytes.
//!
//! ```rust
//! use miju_codec::msgpack::{MsgPackCodec, MsgPackCodecError};
//! use miju_core::backend::codec::Codec;
//!
//! let bytes = MsgPackCodec.encode(&vec![1_u32, 2, 3])?;
//! let decoded: Vec<u32> = MsgPackCodec.decode(&bytes)?;
//! assert_eq!(decoded, vec![1, 2, 3]);
//! # Ok::<(), MsgPackCodecError>(())
//! ```

use miju_core::backend::codec::Codec;
use serde::{Deserialize, Serialize};

/// MsgPack encoding and decoding (positional struct arrays).
///
/// Structs using `#[serde(skip_serializing_if = "...")]` must use
/// [`MsgPackNamedCodec`] instead to avoid decode errors or shifted fields.
#[derive(Debug, Clone, Default)]
pub struct MsgPackCodec;

impl MsgPackCodec {
    /// Returns a MessagePack codec that encodes structs as named maps.
    #[must_use]
    pub const fn named() -> MsgPackNamedCodec {
        MsgPackNamedCodec
    }
}

/// MsgPack encoding and decoding using named map fields for structs.
#[derive(Debug, Clone, Default)]
pub struct MsgPackNamedCodec;

impl<T: Serialize + for<'de> Deserialize<'de>> Codec<T> for MsgPackNamedCodec {
    type Compact = Vec<u8>;
    type Error = MsgPackCodecError;
    fn encode(&self, input: &T) -> Result<Vec<u8>, Self::Error> {
        Ok(rmp_serde::to_vec_named(input)?)
    }

    fn decode(&self, compact: &Vec<u8>) -> Result<T, Self::Error> {
        Ok(rmp_serde::from_slice(compact)?)
    }
}

/// Errors that can occur during MsgPack encoding/decoding
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum MsgPackCodecError {
    /// Error during encoding
    #[error("Encoding error: {0}")]
    EncodeError(#[from] rmp_serde::encode::Error),
    /// Error during decoding
    #[error("Decoding error: {0}")]
    DecodeError(#[from] rmp_serde::decode::Error),
}

impl<T: Serialize + for<'de> Deserialize<'de>> Codec<T> for MsgPackCodec {
    type Compact = Vec<u8>;
    type Error = MsgPackCodecError;
    fn encode(&self, input: &T) -> Result<Vec<u8>, Self::Error> {
        Ok(rmp_serde::to_vec(input)?)
    }

    fn decode(&self, compact: &Vec<u8>) -> Result<T, Self::Error> {
        Ok(rmp_serde::from_slice(compact)?)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct TestStruct {
        id: u32,
        name: String,
    }

    #[test]
    fn test_encode_decode_roundtrip() {
        let original = TestStruct {
            id: 1,
            name: "Test".to_owned(),
        };

        // Encode the original struct
        let encoded = MsgPackCodec.encode(&original).expect("Encoding failed");
        assert_eq!(encoded, vec![0x92, 0x01, 0xa4, b'T', b'e', b's', b't']);

        // Decode back to struct
        let decoded: TestStruct = MsgPackCodec.decode(&encoded).expect("Decoding failed");

        // Assert that the original and decoded structs are equal
        assert_eq!(original, decoded);
    }

    #[test]
    fn test_decode_invalid_input() {
        let decoded: Result<TestStruct, _> = MsgPackCodec.decode(&vec![]);
        assert!(matches!(decoded, Err(MsgPackCodecError::DecodeError(_))));
    }

    #[test]
    fn test_decode_accepts_trailing_bytes() {
        let mut encoded = MsgPackCodec.encode(&42_u32).unwrap();
        assert_eq!(encoded, vec![42]);
        encoded.extend_from_slice(&[0xff, 0xff]);
        let decoded: u32 = MsgPackCodec.decode(&encoded).unwrap();
        assert_eq!(decoded, 42);
    }

    #[test]
    fn test_encode_error() {
        #[derive(Deserialize)]
        struct FailingValue;

        impl Serialize for FailingValue {
            fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("encoding rejected"))
            }
        }

        assert!(matches!(
            MsgPackCodec.encode(&FailingValue),
            Err(MsgPackCodecError::EncodeError(_))
        ));
    }

    #[test]
    fn named_codec_round_trips_skip_serializing_if() {
        #[derive(Serialize, Deserialize, Debug, PartialEq)]
        struct OptionalFields {
            #[serde(skip_serializing_if = "Option::is_none", default)]
            first: Option<String>,
            #[serde(skip_serializing_if = "Option::is_none", default)]
            second: Option<u32>,
            present: bool,
        }

        let original = OptionalFields {
            first: None,
            second: Some(9),
            present: true,
        };
        let encoded = MsgPackCodec::named().encode(&original).unwrap();
        let decoded: OptionalFields = MsgPackNamedCodec.decode(&encoded).unwrap();
        assert_eq!(original, decoded);
    }
}
