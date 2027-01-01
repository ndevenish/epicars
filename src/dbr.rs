#![allow(dead_code)]

//! Represent CA DBR representations, for data interchange.
//!
//! CA defines thirty-five [DBR] kinds as special structures used to transfer data back
//! and forth. These can be broken down into seven basic array types, which define the
//! data, and five categories of attached metadata. This module models this, and
//! provides tools for handling generic data, converting between data types, and
//! serialization/deserialization for communication over CA.
//!
//! The basic types are enumerated in [`DbrBasicType`] and are represented in
//! [`DbrValue`] - all numeric data types in CA are signed, most can represent arrays
//! (in this crate, not necessarily in the epics-base implementation of CA). The
//! options, and the native type used to represent, are:
//! - [`DbrValue::Char`] ([`Vec<i8>`])
//! - [`DbrValue::Int`] ([`Vec<i16>`])
//! - [`DbrValue::Long`] ([`Vec<i32>`])
//! - [`DbrValue::Float`] ([`Vec<f32>`])
//! - [`DbrValue::Double`] ([`Vec<f64>`])
//! - [`DbrValue::Enum`] ([`u16`] by encoding) which is a special case - it reresents an
//!   index of an array of `[[u8; 26]; 16]` string options, stored on [`Dbr::Graphics`]
//!   and [`Dbr::Control`]. There is not yet any way to set these for a PV.
//! - [`DbrValue::String`] - natively in CA this is a `[u8; 40]`, but for interchange
//!   here is represented by [`Vec<String>`], and is converted back and forth to
//!   fixed-length as required for communication. There is minimal support for
//!   manupulating this type, because mostly strings are implemented as Char arrays "in
//!   the wild" of our facility, and I am currently unsure whether this is practically
//!   ever manipulated as an array.
//!
//! The protocol also defines `SHORT` as an alias for `INT` - this is ignored here to
//! avoid excessive confusion.
//!
//! In CA, these seven data types can be sent with five kinds of metadata attached.
//! These are enumerated by [`DbrCategory`] and represented by [`Dbr`]. The five
//! categories are:
//! - [`Dbr::Basic`] - No extra metadata included, just the plain data value.
//! - [`Dbr::Status`] - Carries information about alarm status and severity in addition
//!   to the data.
//! - [`Dbr::Time`] - All of the information from [`Dbr::Status`], but with associated
//!   timestamp information.
//! - [`Dbr::Graphics`] - Information about the represented value, e.g. units and limits.
//!   For an enum, this is the name of each value. **There is not yet any way to set these
//!   for a PV**, so the server sends defaults.
//! - [`Dbr::Control`] - All of the information from [`Dbr::Graphics`], and for numbers, the
//!   limits on what can be written.
//!
//! In addition, there are four not-generically typed DBR Kinds:
//! - `Dbr::PutAckT` - Alert related, unimplemented
//! - `Dbr::PutAckS` - Alert related, unimplemented
//! - `Dbr::STSack_String` - Status related, unimplemented
//! - [`Dbr::ClassName`] - Returns the EPICS record type for the PV.
//!
//! Both [`DbrCategory`] and [`DbrBasicType`] are combined in the [`DbrType`] struct,
//! which provides interfaces to convert to/from the integer representation of types
//! used by the CA protocol.
//!
//! [DBR]:
//!     https://docs.epics-controls.org/en/latest/internal/ca_protocol.html#payload-data-types
//!
use nom::{
    IResult, Parser,
    bytes::complete::take,
    multi::count,
    number::complete::{be_f32, be_f64, be_i8, be_i16, be_i32, be_u8, be_u16, be_u32},
};
use num::{Bounded, NumCast, cast::AsPrimitive, traits::ToBytes};
use std::{
    cmp,
    convert::TryFrom,
    fmt::{Debug, LowerExp},
    io::{self, Cursor},
    num::NonZeroUsize,
    str::FromStr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::{
    messages::ErrorCondition,
    value::meta::{Control, Display},
};

// Constants from EPICS
pub(crate) const MAX_STRING_SIZE: usize = 40;
const MAX_UNITS_SIZE: usize = 8;
const MAX_ENUM_STRING_SIZE: usize = 26;
const MAX_ENUM_STATES: usize = 16;

/// Encode a String to go in a field of `max_length` bytes, leaving space for a final null
///
/// Problem: We want to convert a string to a byte sequence but never a length >=
/// 40 (the fixed length of EPICS CA Strings). But we can't convert and truncate
/// because although we don't _expect_ to ever handle non-ASCII it technically
/// isn't guaranteed. So, convert one-character-at-a-time until the length would
/// go over.
fn string_to_fixed_length_bytes(value: &str, max_length: usize) -> Vec<u8> {
    let mut buffer = Vec::with_capacity(max_length);
    for c in value.chars() {
        if buffer.len() + c.len_utf8() < max_length {
            let mut char_buffer = [0u8; 4];
            buffer.extend_from_slice(c.encode_utf8(&mut char_buffer).as_bytes());
        } else {
            break;
        }
    }
    buffer
}

/// Read a string from a fixed-length field, which ends early if there is a null
///
/// Servers can send any bytes here, and are often not using UTF-8.
fn string_from_fixed_length_bytes(data: &[u8]) -> String {
    let length = data.iter().position(|&c| c == 0x00).unwrap_or(data.len());
    String::from_utf8_lossy(&data[..length]).into_owned()
}

/// Represent actual data transferred over CA
#[derive(Clone, Debug, PartialEq)]
pub enum DbrValue {
    Enum(u16),
    String(Vec<String>),
    Char(Vec<i8>),
    Int(Vec<i16>),
    Long(Vec<i32>),
    Float(Vec<f32>),
    Double(Vec<f64>),
}
/// Error returned when trying to resize a DBR but it's a data type that can't
#[derive(Debug)]
pub struct DbrValueIsEnumError;

/// Types of errors that can be returned from [`DbrValue::parse_into`]
#[derive(Debug)]
pub enum DbrParseError {
    SelfIsNotString,
    CannotParse(String),
}

impl DbrValue {
    pub fn get_default_record_type(&self) -> String {
        match self {
            DbrValue::Enum(_) => "mbbo".to_string(),
            DbrValue::String(_) => "waveform".to_string(),
            DbrValue::Char(_) => "longout".to_string(),
            DbrValue::Int(_) => "longout".to_string(),
            DbrValue::Long(_) => "longout".to_string(),
            DbrValue::Float(_) => "aao".to_string(),
            DbrValue::Double(_) => "aao".to_string(),
        }
    }
    pub fn get_count(&self) -> usize {
        match self {
            DbrValue::Enum(_) => 1,
            DbrValue::String(val) => val.len(),
            DbrValue::Char(val) => val.len(),
            DbrValue::Int(val) => val.len(),
            DbrValue::Long(val) => val.len(),
            DbrValue::Float(val) => val.len(),
            DbrValue::Double(val) => val.len(),
        }
    }
    pub fn get_type(&self) -> DbrBasicType {
        match self {
            DbrValue::Enum(_) => DbrBasicType::Enum,
            DbrValue::String(_) => DbrBasicType::String,
            DbrValue::Char(_) => DbrBasicType::Char,
            DbrValue::Int(_) => DbrBasicType::Int,
            DbrValue::Long(_) => DbrBasicType::Long,
            DbrValue::Float(_) => DbrBasicType::Float,
            DbrValue::Double(_) => DbrBasicType::Double,
        }
    }

    /// Convert a DbrValue::String to another data type by parsing the numeric string
    ///
    /// Fails if the DbrValue is not String or if the value cannot be parsed. Asking
    /// for a convertion from String->String just copies without doing any extra parsing.
    pub fn parse_into(&self, basic_type: DbrBasicType) -> Result<DbrValue, DbrParseError> {
        let DbrValue::String(val) = self else {
            return Err(DbrParseError::SelfIsNotString);
        };
        Ok(match basic_type {
            DbrBasicType::Enum => todo!(),
            DbrBasicType::String => self.clone(),
            DbrBasicType::Char => DbrValue::Char(
                val.iter()
                    .map(|s| s.parse().map_err(|_| DbrParseError::CannotParse(s.clone())))
                    .collect::<Result<Vec<_>, DbrParseError>>()?,
            ),
            DbrBasicType::Int => DbrValue::Int(
                val.iter()
                    .map(|s| s.parse().map_err(|_| DbrParseError::CannotParse(s.clone())))
                    .collect::<Result<Vec<_>, DbrParseError>>()?,
            ),
            DbrBasicType::Long => DbrValue::Long(
                val.iter()
                    .map(|s| s.parse().map_err(|_| DbrParseError::CannotParse(s.clone())))
                    .collect::<Result<Vec<_>, DbrParseError>>()?,
            ),
            DbrBasicType::Float => DbrValue::Float(
                val.iter()
                    .map(|s| s.parse().map_err(|_| DbrParseError::CannotParse(s.clone())))
                    .collect::<Result<Vec<_>, DbrParseError>>()?,
            ),
            DbrBasicType::Double => DbrValue::Double(
                val.iter()
                    .map(|s| s.parse().map_err(|_| DbrParseError::CannotParse(s.clone())))
                    .collect::<Result<Vec<_>, DbrParseError>>()?,
            ),
        })
    }

    /// Convert to another type, if every item can be
    ///
    /// Numbers become the shortest text that is still the same number. `Char` is taken to be
    /// text already, so becomes a single string, and a single string becomes its bytes.
    pub fn convert_to(&self, basic_type: DbrBasicType) -> Result<DbrValue, ErrorCondition> {
        /// Utility function so that we don't have to repeat the map iter conversion
        fn _try_convert_vec<T, U>(from: &[T]) -> Result<Vec<U>, ErrorCondition>
        where
            T: Copy + NumCast,
            U: NumCast,
        {
            from.iter()
                .map(|n| NumCast::from(*n).ok_or(ErrorCondition::NoConvert))
                .collect()
        }
        /// Convert a single-item string to a numeric array
        fn _encode_string<T>(from: &Vec<String>) -> Result<Vec<T>, ErrorCondition>
        where
            T: Copy + 'static,
            u8: AsPrimitive<T>,
        {
            Ok(match from.as_slice() {
                [] => Vec::new(),
                [val] => val.as_bytes().iter().map(|c| c.as_()).collect(),
                _ => Err(ErrorCondition::NoConvert)?,
            })
        }

        Ok(match basic_type {
            DbrBasicType::Char => match self {
                DbrValue::Char(_val) => self.clone(),
                DbrValue::Int(val) => DbrValue::Char(_try_convert_vec(val)?),
                DbrValue::Long(val) => DbrValue::Char(_try_convert_vec(val)?),
                DbrValue::Float(val) => DbrValue::Char(_try_convert_vec(val)?),
                DbrValue::Double(val) => DbrValue::Char(_try_convert_vec(val)?),
                DbrValue::String(val) => DbrValue::Char(_encode_string(val)?),
                DbrValue::Enum(val) => {
                    DbrValue::Char(vec![NumCast::from(*val).ok_or(ErrorCondition::NoConvert)?])
                }
            },
            DbrBasicType::Int => match self {
                DbrValue::Char(val) => DbrValue::Int(_try_convert_vec(val)?),
                DbrValue::Int(_val) => self.clone(),
                DbrValue::Long(val) => DbrValue::Int(_try_convert_vec(val)?),
                DbrValue::Float(val) => DbrValue::Int(_try_convert_vec(val)?),
                DbrValue::Double(val) => DbrValue::Int(_try_convert_vec(val)?),
                DbrValue::String(val) => DbrValue::Int(_encode_string(val)?),
                DbrValue::Enum(val) => {
                    DbrValue::Int(vec![NumCast::from(*val).ok_or(ErrorCondition::NoConvert)?])
                }
            },
            DbrBasicType::Long => match self {
                DbrValue::Char(val) => DbrValue::Long(_try_convert_vec(val)?),
                DbrValue::Int(val) => DbrValue::Long(_try_convert_vec(val)?),
                DbrValue::Long(_val) => self.clone(),
                DbrValue::Float(val) => DbrValue::Long(_try_convert_vec(val)?),
                DbrValue::Double(val) => DbrValue::Long(_try_convert_vec(val)?),
                DbrValue::String(val) => DbrValue::Long(_encode_string(val)?),
                DbrValue::Enum(val) => {
                    DbrValue::Long(vec![NumCast::from(*val).ok_or(ErrorCondition::NoConvert)?])
                }
            },
            DbrBasicType::Float => match self {
                DbrValue::Char(val) => DbrValue::Float(_try_convert_vec(val)?),
                DbrValue::Int(val) => DbrValue::Float(_try_convert_vec(val)?),
                DbrValue::Long(val) => DbrValue::Float(_try_convert_vec(val)?),
                DbrValue::Float(_val) => self.clone(),
                DbrValue::Double(val) => DbrValue::Float(_try_convert_vec(val)?),
                DbrValue::String(val) => DbrValue::Float(_encode_string(val)?),
                DbrValue::Enum(val) => {
                    DbrValue::Float(vec![NumCast::from(*val).ok_or(ErrorCondition::NoConvert)?])
                }
            },
            DbrBasicType::Double => match self {
                DbrValue::Char(val) => DbrValue::Double(_try_convert_vec(val)?),
                DbrValue::Int(val) => DbrValue::Double(_try_convert_vec(val)?),
                DbrValue::Long(val) => DbrValue::Double(_try_convert_vec(val)?),
                DbrValue::Float(val) => DbrValue::Double(_try_convert_vec(val)?),
                DbrValue::Double(_val) => self.clone(),
                DbrValue::String(val) => DbrValue::Double(_encode_string(val)?),
                DbrValue::Enum(val) => {
                    DbrValue::Double(vec![NumCast::from(*val).ok_or(ErrorCondition::NoConvert)?])
                }
            },
            DbrBasicType::String => match self {
                DbrValue::String(_) => self.clone(),
                DbrValue::Char(val) => DbrValue::String(vec![
                    String::from_utf8(val.iter().map(|c| *c as u8).collect())
                        .map_err(|_| ErrorCondition::NoConvert)?,
                ]),
                DbrValue::Int(val) => DbrValue::String(val.iter().map(number_to_text).collect()),
                DbrValue::Long(val) => DbrValue::String(val.iter().map(number_to_text).collect()),
                DbrValue::Float(val) => DbrValue::String(val.iter().map(number_to_text).collect()),
                DbrValue::Double(val) => DbrValue::String(val.iter().map(number_to_text).collect()),
                // This should be the name of the choice, which is not known here
                DbrValue::Enum(_) => return Err(ErrorCondition::UnavailInServ),
            },
            DbrBasicType::Enum => match self {
                DbrValue::Enum(_val) => self.clone(),
                _ => return Err(ErrorCondition::NoConvert),
            },
        })
    }

    /// Encode the value contents of a DBR into a byte vector
    ///
    /// If max_elems is `None`, then all elements available will be returned.
    ///
    /// Returns the number of elements along with the bytes
    pub fn to_bytes(&self, max_elems: Option<NonZeroUsize>) -> (usize, Vec<u8>) {
        let elements = if let Some(max_elem) = max_elems {
            cmp::min(max_elem.into(), self.get_count())
        } else {
            self.get_count()
        };

        (
            elements,
            match self {
                DbrValue::Enum(val) => val.to_be_bytes().to_vec(),
                DbrValue::String(val) => val
                    .iter()
                    .take(elements)
                    .flat_map(|v| {
                        let mut buf = string_to_fixed_length_bytes(v, MAX_STRING_SIZE);
                        buf.resize(MAX_STRING_SIZE, 0u8);
                        buf
                    })
                    .collect(),
                DbrValue::Char(val) => val
                    .iter()
                    .take(elements)
                    .flat_map(|v| v.to_be_bytes())
                    .collect(),
                DbrValue::Int(val) => val
                    .iter()
                    .take(elements)
                    .flat_map(|v| v.to_be_bytes())
                    .collect(),
                DbrValue::Long(val) => val
                    .iter()
                    .take(elements)
                    .flat_map(|v| v.to_be_bytes())
                    .collect(),
                DbrValue::Float(val) => val
                    .iter()
                    .take(elements)
                    .flat_map(|v| v.to_be_bytes())
                    .collect(),
                DbrValue::Double(val) => val
                    .iter()
                    .take(elements)
                    .flat_map(|v| v.to_be_bytes())
                    .collect(),
            },
        )
    }

    pub fn decode_value(
        data_type: DbrBasicType,
        item_count: usize,
        data: &[u8],
    ) -> Result<DbrValue, nom::Err<nom::error::Error<&[u8]>>> {
        match data_type {
            DbrBasicType::Enum => {
                // Multiple item count makes no sense for enum
                if item_count != 1 {
                    return Err(nom::Err::Failure(nom::error::Error::new(
                        data,
                        nom::error::ErrorKind::Verify,
                    )));
                }
                Ok(DbrValue::Enum(be_u16.parse(data)?.1))
            }
            DbrBasicType::String => Ok(DbrValue::String(
                data.chunks(40)
                    .map(string_from_fixed_length_bytes)
                    .take(item_count)
                    .collect(),
            )),
            DbrBasicType::Char => Ok(DbrValue::Char(count(be_i8, item_count).parse(data)?.1)),
            DbrBasicType::Int => Ok(DbrValue::Int(count(be_i16, item_count).parse(data)?.1)),
            DbrBasicType::Long => Ok(DbrValue::Long(count(be_i32, item_count).parse(data)?.1)),
            DbrBasicType::Float => Ok(DbrValue::Float(count(be_f32, item_count).parse(data)?.1)),
            DbrBasicType::Double => Ok(DbrValue::Double(count(be_f64, item_count).parse(data)?.1)),
        }
    }

    pub fn resize(&mut self, to_size: usize) -> Result<(), DbrValueIsEnumError> {
        match self {
            DbrValue::Enum(_) => Err(DbrValueIsEnumError)?,
            DbrValue::String(items) => items.resize(to_size, String::new()),
            DbrValue::Char(items) => items.resize(to_size, 0),
            DbrValue::Int(items) => items.resize(to_size, 0),
            DbrValue::Long(items) => items.resize(to_size, 0),
            DbrValue::Float(items) => items.resize(to_size, 0.0),
            DbrValue::Double(items) => items.resize(to_size, 0.0),
        };
        Ok(())
    }
}

/// Implement a From<datatype> for a specific dbrvalue kind
macro_rules! impl_dbrvalue_conversions_between {
    ($variant:ident, $typ:ty) => {
        impl From<&$typ> for DbrValue {
            fn from(value: &$typ) -> Self {
                DbrValue::$variant(vec![value.clone()])
            }
        }
        impl TryFrom<&DbrValue> for $typ {
            type Error = ErrorCondition;
            fn try_from(value: &DbrValue) -> Result<Self, Self::Error> {
                Ok(match value.convert_to(DbrBasicType::$variant)? {
                    DbrValue::$variant(v) => v.first().ok_or(ErrorCondition::NoConvert)?.clone(),
                    _ => unreachable!(),
                })
            }
        }
        impl TryFrom<DbrValue> for $typ {
            type Error = ErrorCondition;
            fn try_from(value: DbrValue) -> Result<Self, Self::Error> {
                Ok(match value.convert_to(DbrBasicType::$variant)? {
                    DbrValue::$variant(v) => {
                        v.into_iter().nth(0).ok_or(ErrorCondition::NoConvert)?
                    }
                    _ => unreachable!(),
                })
            }
        }
    };
}
impl_dbrvalue_conversions_between!(Char, i8);
impl_dbrvalue_conversions_between!(Int, i16);
impl_dbrvalue_conversions_between!(Long, i32);
impl_dbrvalue_conversions_between!(Float, f32);
impl_dbrvalue_conversions_between!(Double, f64);

impl TryFrom<&DbrValue> for DbrValue {
    type Error = ();

    fn try_from(value: &DbrValue) -> Result<Self, Self::Error> {
        Ok(value.clone())
    }
}

// String is special, a lone string encodes as Char
impl From<String> for DbrValue {
    fn from(value: String) -> Self {
        DbrValue::Char(value.as_bytes().iter().map(|&v| v as i8).collect())
    }
}
impl From<&str> for DbrValue {
    fn from(value: &str) -> Self {
        DbrValue::Char(
            value
                .to_string()
                .as_bytes()
                .iter()
                .map(|&v| v as i8)
                .collect(),
        )
    }
}
impl TryFrom<DbrValue> for String {
    type Error = ErrorCondition;

    fn try_from(value: DbrValue) -> Result<Self, Self::Error> {
        match value {
            DbrValue::Char(items) => {
                let as_unsigned: Vec<u8> = items
                    .into_iter()
                    .map(|v| v as u8)
                    .take_while(|c| *c != 0)
                    .collect();
                Ok(String::from_utf8(as_unsigned).map_err(|_| ErrorCondition::NoConvert)?)
            }
            DbrValue::String(items) => items.into_iter().next().ok_or(ErrorCondition::NoConvert),
            _ => Err(ErrorCondition::NoConvert),
        }
    }
}
impl TryFrom<&DbrValue> for String {
    type Error = ErrorCondition;

    fn try_from(value: &DbrValue) -> Result<Self, Self::Error> {
        match value {
            DbrValue::Char(items) => {
                let as_unsigned: Vec<u8> = items
                    .iter()
                    .map(|v| *v as u8)
                    .take_while(|c| *c != 0)
                    .collect();
                Ok(String::from_utf8(as_unsigned).map_err(|_| ErrorCondition::NoConvert)?)
            }
            DbrValue::String(items) => items.first().cloned().ok_or(ErrorCondition::NoConvert),
            _ => Err(ErrorCondition::NoConvert),
        }
    }
}

impl From<bool> for DbrValue {
    fn from(value: bool) -> Self {
        DbrValue::Char(vec![if value { 1 } else { 0 }])
    }
}
impl TryFrom<DbrValue> for bool {
    type Error = ErrorCondition;

    fn try_from(value: DbrValue) -> Result<Self, Self::Error> {
        match value
            .convert_to(DbrBasicType::Char)
            .map_err(|_| ErrorCondition::NoConvert)?
        {
            DbrValue::Char(items) => Ok(items.first() != Some(&0)),
            _ => unreachable!(),
        }
    }
}
impl TryFrom<&DbrValue> for bool {
    type Error = ErrorCondition;

    fn try_from(value: &DbrValue) -> Result<Self, Self::Error> {
        match value
            .convert_to(DbrBasicType::Char)
            .map_err(|_| ErrorCondition::NoConvert)?
        {
            DbrValue::Char(items) => Ok(items.first() != Some(&0)),
            _ => unreachable!(),
        }
    }
}
// Implement From<Vec<datatype>> for a specific DBR Kind
macro_rules! impl_vec_dbrvalue_conversions_between {
    ($variant:ident, $typ:ty) => {
        impl From<$typ> for DbrValue {
            fn from(value: $typ) -> Self {
                DbrValue::$variant(value)
            }
        }
        impl From<&$typ> for DbrValue {
            fn from(value: &$typ) -> Self {
                DbrValue::$variant(value.clone())
            }
        }
        impl TryFrom<&DbrValue> for $typ {
            type Error = ErrorCondition;
            fn try_from(value: &DbrValue) -> Result<Self, Self::Error> {
                Ok(match value.convert_to(DbrBasicType::$variant)? {
                    DbrValue::$variant(v) => v,
                    _ => unreachable!(),
                })
            }
        }
        impl TryFrom<DbrValue> for $typ {
            type Error = ErrorCondition;
            fn try_from(value: DbrValue) -> Result<Self, Self::Error> {
                Ok(match value.convert_to(DbrBasicType::$variant)? {
                    DbrValue::$variant(v) => v,
                    _ => unreachable!(),
                })
            }
        }
    };
}

impl_vec_dbrvalue_conversions_between!(String, Vec<String>);
impl_vec_dbrvalue_conversions_between!(Char, Vec<i8>);
impl_vec_dbrvalue_conversions_between!(Int, Vec<i16>);
impl_vec_dbrvalue_conversions_between!(Long, Vec<i32>);
impl_vec_dbrvalue_conversions_between!(Float, Vec<f32>);
impl_vec_dbrvalue_conversions_between!(Double, Vec<f64>);

macro_rules! impl_dbrvalue_copy_conversions_between {
    ($variant:ident, $typ:ty) => {
        impl From<$typ> for DbrValue {
            fn from(value: $typ) -> Self {
                DbrValue::$variant(vec![value])
            }
        }
    };
}
impl_dbrvalue_copy_conversions_between!(Char, i8);
impl_dbrvalue_copy_conversions_between!(Int, i16);
impl_dbrvalue_copy_conversions_between!(Long, i32);
impl_dbrvalue_copy_conversions_between!(Float, f32);
impl_dbrvalue_copy_conversions_between!(Double, f64);

pub trait DefaultEpicsClass {
    fn get_default_record_type() -> Option<&'static str>;

    /// Whether this is text that is kept as a `Char` array, and not an array of numbers
    ///
    /// A CA string written to text replaces it, but one written to numbers is parsed.
    fn is_text() -> bool {
        false
    }
}

macro_rules! impl_default_record_type {
    ($typ:ty, $kind:literal) => {
        impl DefaultEpicsClass for $typ {
            fn get_default_record_type() -> Option<&'static str> {
                Some($kind)
            }
        }
    };
}
impl_default_record_type!(bool, "bo");
impl_default_record_type!(i8, "longout");
impl_default_record_type!(i16, "longout");
impl_default_record_type!(i32, "longout");
impl_default_record_type!(f32, "ao");
impl_default_record_type!(f64, "ao");
impl DefaultEpicsClass for String {
    fn get_default_record_type() -> Option<&'static str> {
        Some("waveform")
    }
    fn is_text() -> bool {
        true
    }
}

impl_default_record_type!(Vec<i8>, "waveform");
impl_default_record_type!(Vec<i16>, "waveform");
impl_default_record_type!(Vec<i32>, "waveform");
impl_default_record_type!(Vec<f32>, "aao");
impl_default_record_type!(Vec<f64>, "aao");
impl_default_record_type!(Vec<String>, "waveform");

/// Write a number so that it fits in a CA string, where a shortened one would be wrong
fn number_to_text<T: std::fmt::Display + LowerExp>(number: &T) -> String {
    let text = number.to_string();
    if text.len() < MAX_STRING_SIZE {
        text
    } else {
        format!("{number:e}")
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Limits<T: num_traits::Bounded + ToBytes> {
    display_limits: (T, T),
    alarm_limits: (T, T),
    warning_limits: (T, T),
}
impl<T: Bounded + ToBytes> Limits<T> {
    fn to_be_bytes(&self) -> Vec<u8> {
        let (d_l, d_u) = &self.display_limits;
        let (a_l, a_u) = &self.alarm_limits;
        let (w_l, w_u) = &self.warning_limits;

        let values = [d_u, d_l, a_u, w_u, w_l, a_l];
        values
            .iter()
            .flat_map(|v| v.to_be_bytes().as_ref().to_vec())
            .collect()
    }

    /// The reverse of [`Limits::to_be_bytes`], given how to parse a single number
    fn parse<'a>(
        mut number: impl FnMut(&'a [u8]) -> IResult<&'a [u8], T>,
        data: &'a [u8],
    ) -> IResult<&'a [u8], Self> {
        let (data, display_upper) = number(data)?;
        let (data, display_lower) = number(data)?;
        let (data, alarm_upper) = number(data)?;
        let (data, warning_upper) = number(data)?;
        let (data, warning_lower) = number(data)?;
        let (data, alarm_lower) = number(data)?;
        Ok((
            data,
            Self {
                display_limits: (display_lower, display_upper),
                alarm_limits: (alarm_lower, alarm_upper),
                warning_limits: (warning_lower, warning_upper),
            },
        ))
    }
}
impl<T: Bounded + ToBytes> Default for Limits<T> {
    fn default() -> Self {
        Self {
            display_limits: (T::min_value(), T::max_value()),
            alarm_limits: (T::min_value(), T::max_value()),
            warning_limits: (T::min_value(), T::max_value()),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum DbrGraphics {
    Enum {
        /// The name of each value. CA only allows 16 of these, of up to 25 bytes.
        choices: Vec<String>,
    },
    String,
    Char {
        units: String,
        /// These are unsigned in CA, unlike the values in [`DbrValue::Char`]
        limits: Limits<u8>,
    },
    Int {
        units: String,
        limits: Limits<i16>,
    },
    Long {
        units: String,
        limits: Limits<i32>,
    },
    Float {
        units: String,
        limits: Limits<f32>,
        precision: i16,
    },
    Double {
        units: String,
        limits: Limits<f64>,
        precision: i16,
    },
}

impl DbrGraphics {
    fn default_for(kind: DbrBasicType) -> Self {
        match kind {
            DbrBasicType::String => DbrGraphics::String,
            DbrBasicType::Enum => DbrGraphics::Enum {
                choices: Vec::new(),
            },
            DbrBasicType::Int => DbrGraphics::Int {
                units: String::new(),
                limits: Limits::default(),
            },
            DbrBasicType::Char => DbrGraphics::Char {
                units: String::new(),
                limits: Limits::default(),
            },
            DbrBasicType::Long => DbrGraphics::Long {
                units: String::new(),
                limits: Limits::default(),
            },
            DbrBasicType::Float => DbrGraphics::Float {
                units: String::new(),
                limits: Limits::default(),
                precision: 0,
            },
            DbrBasicType::Double => DbrGraphics::Double {
                units: String::new(),
                limits: Limits::default(),
                precision: 0,
            },
        }
    }
    /// The part of this that does not depend on the protocol, for numbers
    ///
    /// This leaves out the alarm and warning limits, and the choices of an enum, as
    /// [`Display`] does not have them yet.
    pub(crate) fn to_display(&self) -> Option<Display> {
        fn display<T: Bounded + ToBytes + AsPrimitive<f64>>(
            units: &str,
            limits: &Limits<T>,
            precision: i16,
        ) -> Option<Display> {
            Some(Display {
                limit_low: limits.display_limits.0.as_(),
                limit_high: limits.display_limits.1.as_(),
                units: units.to_string(),
                precision: precision.into(),
                ..Default::default()
            })
        }
        match self {
            DbrGraphics::Enum { .. } | DbrGraphics::String => None,
            DbrGraphics::Char { units, limits } => display(units, limits, 0),
            DbrGraphics::Int { units, limits } => display(units, limits, 0),
            DbrGraphics::Long { units, limits } => display(units, limits, 0),
            DbrGraphics::Float {
                units,
                limits,
                precision,
            } => display(units, limits, *precision),
            DbrGraphics::Double {
                units,
                limits,
                precision,
            } => display(units, limits, *precision),
        }
    }

    /// The reverse of [`DbrGraphics::to_display`], with defaults for anything it leaves out
    ///
    /// Limits that do not fit in the type become the nearest that do.
    pub(crate) fn from_display(kind: DbrBasicType, display: &Display) -> Self {
        fn limits<T>(display: &Display) -> Limits<T>
        where
            T: Bounded + ToBytes + Copy + 'static,
            f64: AsPrimitive<T>,
        {
            let mut limits = Limits::default();
            if display.has_limits() {
                limits.display_limits = (display.limit_low.as_(), display.limit_high.as_());
            }
            limits
        }
        let units = display.units.clone();
        let precision = display
            .precision
            .clamp(i16::MIN.into(), i16::MAX.into())
            .as_();
        match kind {
            DbrBasicType::String | DbrBasicType::Enum => Self::default_for(kind),
            DbrBasicType::Char => DbrGraphics::Char {
                units,
                limits: limits(display),
            },
            DbrBasicType::Int => DbrGraphics::Int {
                units,
                limits: limits(display),
            },
            DbrBasicType::Long => DbrGraphics::Long {
                units,
                limits: limits(display),
            },
            DbrBasicType::Float => DbrGraphics::Float {
                units,
                limits: limits(display),
                precision,
            },
            DbrBasicType::Double => DbrGraphics::Double {
                units,
                limits: limits(display),
                precision,
            },
        }
    }

    fn to_bytes(&self) -> Vec<u8> {
        match self {
            DbrGraphics::Enum { choices } => {
                let choices = &choices[..choices.len().min(MAX_ENUM_STATES)];
                let mut out = (choices.len() as u16).to_be_bytes().to_vec();
                for choice in choices {
                    let mut choice = string_to_fixed_length_bytes(choice, MAX_ENUM_STRING_SIZE);
                    choice.resize(MAX_ENUM_STRING_SIZE, 0u8);
                    out.append(&mut choice);
                }
                // There is always space for all of them
                out.resize(2 + MAX_ENUM_STATES * MAX_ENUM_STRING_SIZE, 0u8);
                out
            }
            // There is nothing else to say about strings
            DbrGraphics::String => Vec::new(),
            DbrGraphics::Char { units, limits } => Self::numeric_to_bytes(None, units, limits),
            DbrGraphics::Int { units, limits } => Self::numeric_to_bytes(None, units, limits),
            DbrGraphics::Long { units, limits } => Self::numeric_to_bytes(None, units, limits),
            DbrGraphics::Float {
                units,
                limits,
                precision,
            } => Self::numeric_to_bytes(Some(*precision), units, limits),
            DbrGraphics::Double {
                units,
                limits,
                precision,
            } => Self::numeric_to_bytes(Some(*precision), units, limits),
        }
    }

    /// The layout is the same for every numeric type, except that only the floating point
    /// ones have a precision
    fn numeric_to_bytes<T: Bounded + ToBytes>(
        precision: Option<i16>,
        units: &str,
        limits: &Limits<T>,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(precision) = precision {
            out.extend(precision.to_be_bytes());
            // Padding, to align everything that follows
            out.extend([0u8; 2]);
        }
        let mut units = string_to_fixed_length_bytes(units, MAX_UNITS_SIZE);
        units.resize(MAX_UNITS_SIZE, 0u8);
        out.append(&mut units);
        out.append(&mut limits.to_be_bytes());
        out
    }

    fn parse(kind: DbrBasicType, data: &[u8]) -> IResult<&[u8], Self> {
        fn units(data: &[u8]) -> IResult<&[u8], String> {
            let (data, units) = take(MAX_UNITS_SIZE)(data)?;
            Ok((data, string_from_fixed_length_bytes(units)))
        }
        fn precision(data: &[u8]) -> IResult<&[u8], i16> {
            let (data, precision) = be_i16(data)?;
            let (data, _padding) = take(2usize)(data)?;
            Ok((data, precision))
        }

        Ok(match kind {
            DbrBasicType::String => (data, DbrGraphics::String),
            DbrBasicType::Enum => {
                let (data, used) = be_u16(data)?;
                let (data, choices) = take(MAX_ENUM_STATES * MAX_ENUM_STRING_SIZE)(data)?;
                let choices = choices
                    .chunks(MAX_ENUM_STRING_SIZE)
                    .take(used as usize)
                    .map(string_from_fixed_length_bytes)
                    .collect();
                (data, DbrGraphics::Enum { choices })
            }
            DbrBasicType::Char => {
                let (data, units) = units(data)?;
                let (data, limits) = Limits::parse(be_u8, data)?;
                (data, DbrGraphics::Char { units, limits })
            }
            DbrBasicType::Int => {
                let (data, units) = units(data)?;
                let (data, limits) = Limits::parse(be_i16, data)?;
                (data, DbrGraphics::Int { units, limits })
            }
            DbrBasicType::Long => {
                let (data, units) = units(data)?;
                let (data, limits) = Limits::parse(be_i32, data)?;
                (data, DbrGraphics::Long { units, limits })
            }
            DbrBasicType::Float => {
                let (data, precision) = precision(data)?;
                let (data, units) = units(data)?;
                let (data, limits) = Limits::parse(be_f32, data)?;
                (
                    data,
                    DbrGraphics::Float {
                        units,
                        limits,
                        precision,
                    },
                )
            }
            DbrBasicType::Double => {
                let (data, precision) = precision(data)?;
                let (data, units) = units(data)?;
                let (data, limits) = Limits::parse(be_f64, data)?;
                (
                    data,
                    DbrGraphics::Double {
                        units,
                        limits,
                        precision,
                    },
                )
            }
        })
    }
}
/// The lowest and highest values that can be written, in that order.
///
/// CA sends these the other way around.
#[derive(Clone, Debug, PartialEq)]
pub enum DbrControl {
    Enum,
    String,
    /// These are unsigned in CA, unlike the values in [`DbrValue::Char`]
    Char(u8, u8),
    Int(i16, i16),
    Long(i32, i32),
    Float(f32, f32),
    Double(f64, f64),
}

impl DbrControl {
    /// The limits in a form that does not depend on the protocol, for numbers
    pub(crate) fn to_control(&self) -> Option<Control> {
        let (limit_low, limit_high) = match *self {
            DbrControl::Enum | DbrControl::String => return None,
            DbrControl::Char(l, u) => (l.into(), u.into()),
            DbrControl::Int(l, u) => (l.into(), u.into()),
            DbrControl::Long(l, u) => (l.into(), u.into()),
            DbrControl::Float(l, u) => (l.into(), u.into()),
            DbrControl::Double(l, u) => (l, u),
        };
        Some(Control {
            limit_low,
            limit_high,
            ..Default::default()
        })
    }

    /// The reverse of [`DbrControl::to_control`], with the defaults if no limits are set
    ///
    /// Limits that do not fit in the type become the nearest that do.
    pub(crate) fn from_control(kind: DbrBasicType, control: &Control) -> Self {
        if !control.has_limits() {
            return Self::default_for(kind);
        }
        let (l, u) = (control.limit_low, control.limit_high);
        match kind {
            DbrBasicType::String | DbrBasicType::Enum => Self::default_for(kind),
            DbrBasicType::Char => DbrControl::Char(l.as_(), u.as_()),
            DbrBasicType::Int => DbrControl::Int(l.as_(), u.as_()),
            DbrBasicType::Long => DbrControl::Long(l.as_(), u.as_()),
            DbrBasicType::Float => DbrControl::Float(l.as_(), u.as_()),
            DbrBasicType::Double => DbrControl::Double(l, u),
        }
    }

    fn default_for(kind: DbrBasicType) -> Self {
        match kind {
            DbrBasicType::String => DbrControl::String,
            DbrBasicType::Enum => DbrControl::Enum,
            DbrBasicType::Int => DbrControl::Int(i16::MIN, i16::MAX),
            DbrBasicType::Float => DbrControl::Float(f32::MIN, f32::MAX),
            DbrBasicType::Char => DbrControl::Char(u8::MIN, u8::MAX),
            DbrBasicType::Long => DbrControl::Long(i32::MIN, i32::MAX),
            DbrBasicType::Double => DbrControl::Double(f64::MIN, f64::MAX),
        }
    }
    fn to_be_bytes(&self) -> Vec<u8> {
        match self {
            // These have no limits, so are the same as for Graphics
            DbrControl::Enum | DbrControl::String => Vec::new(),
            DbrControl::Char(l, u) => [u, l].iter().flat_map(|v| v.to_be_bytes()).collect(),
            DbrControl::Int(l, u) => [u, l].iter().flat_map(|v| v.to_be_bytes()).collect(),
            DbrControl::Long(l, u) => [u, l].iter().flat_map(|v| v.to_be_bytes()).collect(),
            DbrControl::Float(l, u) => [u, l].iter().flat_map(|v| v.to_be_bytes()).collect(),
            DbrControl::Double(l, u) => [u, l].iter().flat_map(|v| v.to_be_bytes()).collect(),
        }
    }
    fn parse(kind: DbrBasicType, data: &[u8]) -> IResult<&[u8], Self> {
        Ok(match kind {
            DbrBasicType::String => (data, DbrControl::String),
            DbrBasicType::Enum => (data, DbrControl::Enum),
            DbrBasicType::Char => {
                let (data, (u, l)) = (be_u8, be_u8).parse(data)?;
                (data, DbrControl::Char(l, u))
            }
            DbrBasicType::Int => {
                let (data, (u, l)) = (be_i16, be_i16).parse(data)?;
                (data, DbrControl::Int(l, u))
            }
            DbrBasicType::Long => {
                let (data, (u, l)) = (be_i32, be_i32).parse(data)?;
                (data, DbrControl::Long(l, u))
            }
            DbrBasicType::Float => {
                let (data, (u, l)) = (be_f32, be_f32).parse(data)?;
                (data, DbrControl::Float(l, u))
            }
            DbrBasicType::Double => {
                let (data, (u, l)) = (be_f64, be_f64).parse(data)?;
                (data, DbrControl::Double(l, u))
            }
        })
    }
}
/// Basic DBR Data types, independent of category
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum DbrBasicType {
    String = 0,
    Int = 1,
    Float = 2,
    Enum = 3,
    Char = 4,
    Long = 5,
    Double = 6,
}
impl TryFrom<u16> for DbrBasicType {
    type Error = ();
    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            x if x == Self::String as u16 => Ok(Self::String),
            x if x == Self::Int as u16 => Ok(Self::Int),
            x if x == Self::Float as u16 => Ok(Self::Float),
            x if x == Self::Enum as u16 => Ok(Self::Enum),
            x if x == Self::Char as u16 => Ok(Self::Char),
            x if x == Self::Long as u16 => Ok(Self::Long),
            x if x == Self::Double as u16 => Ok(Self::Double),
            _ => Err(()),
        }
    }
}

/// Mapping of DBR categories
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum DbrCategory {
    Basic = 0,
    Status = 1,
    Time = 2,
    Graphics = 3,
    Control = 4,
    /// The special single-valued DBR_CLASS_NAME
    ClassName = 8,
}
impl TryFrom<u16> for DbrCategory {
    type Error = ();
    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            x if x == Self::Basic as u16 => Ok(Self::Basic),
            x if x == Self::Status as u16 => Ok(Self::Status),
            x if x == Self::Time as u16 => Ok(Self::Time),
            x if x == Self::Graphics as u16 => Ok(Self::Graphics),
            x if x == Self::Control as u16 => Ok(Self::Control),
            38 => Ok(Self::ClassName),
            _ => Err(()),
        }
    }
}

/// Represent and translate from ID every possible combination of `DBR_*_*`
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct DbrType {
    pub basic_type: DbrBasicType,
    pub category: DbrCategory,
}

pub const DBR_BASIC_STRING: DbrType = DbrType {
    basic_type: DbrBasicType::String,
    category: DbrCategory::Basic,
};

pub const DBR_CLASS_NAME: DbrType = DbrType {
    basic_type: DbrBasicType::String,
    category: DbrCategory::ClassName,
};

pub const DBR_BASIC_INT: DbrType = DbrType {
    basic_type: DbrBasicType::Int,
    category: DbrCategory::Basic,
};

impl TryFrom<u16> for DbrType {
    type Error = ();
    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            38 => Ok(DBR_CLASS_NAME),
            value if value < 38 => Ok(Self {
                basic_type: (value % 7).try_into()?,
                category: (value / 7).try_into()?,
            }),
            _ => Err(()),
        }
    }
}

impl From<DbrType> for u16 {
    fn from(value: DbrType) -> Self {
        match value {
            // There is only one of these, which is always a string whatever the PV is
            DbrType {
                category: DbrCategory::ClassName,
                ..
            } => 38,
            value => value.category as u16 * 7 + value.basic_type as u16,
        }
    }
}

impl DbrType {
    /// Give the lookup for the padding for each DBR type
    ///
    /// When encoding a return packet, there is a datatype-specific
    /// padding to be inserted between the metadata about the value and
    /// the actual value itself. This is given as a lookup table rather
    /// than a calculations.
    ///
    /// See <https://docs.epics-controls.org/en/latest/internal/ca_protocol.html#payload-data-types>
    pub fn get_metadata_padding(&self) -> usize {
        match (self.category, self.basic_type) {
            (DbrCategory::Status, DbrBasicType::Char) => 1,
            (DbrCategory::Status, DbrBasicType::Double) => 4,
            (DbrCategory::Time, DbrBasicType::Int) => 2,
            (DbrCategory::Time, DbrBasicType::Enum) => 2,
            (DbrCategory::Time, DbrBasicType::Char) => 3,
            (DbrCategory::Time, DbrBasicType::Double) => 4,
            (DbrCategory::Graphics, DbrBasicType::Char) => 1,
            (DbrCategory::Control, DbrBasicType::Char) => 1,
            _ => 0,
        }
    }
    fn new(basic_type: DbrBasicType, category: DbrCategory) -> Self {
        Self {
            basic_type,
            category,
        }
    }
}

impl FromStr for DbrType {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let upper = s.to_uppercase();
        let mut s: &str = &upper;
        if s.starts_with("DBR_") {
            s = &s[4..];
        };
        let category = if s.contains("_") {
            let cats = &s[..s.find("_").unwrap()];
            s = &s[s.find("_").unwrap() + 1..];
            match cats {
                "BASIC" => DbrCategory::Basic,
                "STS" => DbrCategory::Status,
                "TIME" => DbrCategory::Time,
                "GR" => DbrCategory::Graphics,
                "CTRL" => DbrCategory::Control,
                "CLASS" => DbrCategory::ClassName,
                _ => return Err(()),
            }
        } else {
            DbrCategory::Basic
        };
        let kind = match s {
            "STRING" => DbrBasicType::String,
            "INT" => DbrBasicType::Int,
            "SHORT" => DbrBasicType::Int,
            "FLOAT" => DbrBasicType::Float,
            "ENUM" => DbrBasicType::Enum,
            "CHAR" => DbrBasicType::Char,
            "LONG" => DbrBasicType::Long,
            "DOUBLE" => DbrBasicType::Double,
            "NAME" if category == DbrCategory::ClassName => DbrBasicType::String,
            _ => return Err(()),
        };
        if matches!(category, DbrCategory::ClassName) && !matches!(kind, DbrBasicType::String) {
            // Class name is _only_ CLASS_NAME
            return Err(());
        }
        Ok(DbrType {
            basic_type: kind,
            category,
        })
    }
}

/// Represent alarm status of the record
#[derive(Copy, Clone, Debug, Default, PartialEq)]
pub struct Status {
    pub status: i16,
    pub severity: i16,
}

/// Structured unit of exchange for records in the CA protocol
#[derive(Clone, Debug, PartialEq)]
pub enum Dbr {
    /// Value only, with no metadata
    Basic(DbrValue),
    /// Alarm status metadata alongside the record value
    Status {
        status: Status,
        value: DbrValue,
    },
    /// Timestamp, alarm status, and value
    Time {
        status: Status,
        timestamp: SystemTime,
        value: DbrValue,
    },
    Graphics {
        status: Status,
        graphics: DbrGraphics,
        value: DbrValue,
    },
    Control {
        status: Status,
        graphics: DbrGraphics,
        control: DbrControl,
        value: DbrValue,
    },
    ClassName(DbrValue),
}

impl Dbr {
    pub fn take_value(self) -> DbrValue {
        match self {
            Dbr::Basic(value) => value,
            Dbr::Status { value, .. } => value,
            Dbr::Time { value, .. } => value,
            Dbr::Graphics { value, .. } => value,
            Dbr::Control { value, .. } => value,
            Dbr::ClassName(value) => value,
        }
    }
    /// Retrieve the [`DbrValue`] contained by this DBR
    pub fn value(&self) -> &DbrValue {
        match self {
            Dbr::Basic(value) => value,
            Dbr::Status { status: _, value } => value,
            Dbr::Time {
                status: _,
                timestamp: _,
                value,
            } => value,
            Dbr::Graphics { value, .. } => value,
            Dbr::Control { value, .. } => value,
            Dbr::ClassName(value) => value,
        }
    }
    /// If a DBR type encoding alarm status, fetch that
    pub fn status(&self) -> Option<Status> {
        match self {
            Dbr::Basic(_) => None,
            Dbr::Status { status, .. } => Some(*status),
            Dbr::Time { status, .. } => Some(*status),
            Dbr::Graphics { status, .. } => Some(*status),
            Dbr::Control { status, .. } => Some(*status),
            Dbr::ClassName(_) => None,
        }
    }
    pub fn data_type(&self) -> DbrType {
        match self {
            Dbr::Basic(value) => DbrType {
                basic_type: value.get_type(),
                category: DbrCategory::Basic,
            },
            Dbr::Status { status: _, value } => DbrType {
                basic_type: value.get_type(),
                category: DbrCategory::Status,
            },
            Dbr::Time {
                status: _,
                timestamp: _,
                value,
            } => DbrType {
                basic_type: value.get_type(),
                category: DbrCategory::Time,
            },
            Dbr::Graphics { value, .. } => DbrType {
                basic_type: value.get_type(),
                category: DbrCategory::Graphics,
            },
            Dbr::Control { value, .. } => DbrType {
                basic_type: value.get_type(),
                category: DbrCategory::Control,
            },
            Dbr::ClassName(_) => DBR_CLASS_NAME,
        }
    }

    pub fn from_bytes(
        data_type: DbrType,
        data_count: usize,
        data: &[u8],
    ) -> Result<Dbr, nom::Err<nom::error::Error<&[u8]>>> {
        let has_status = !matches!(
            data_type.category,
            DbrCategory::Basic | DbrCategory::ClassName
        );
        let (data, status) = if has_status {
            let (d, (status, severity)) = (be_i16, be_i16).parse(data)?;
            (d, Some(Status { status, severity }))
        } else {
            (data, None)
        };

        let (data, timestamp) = if data_type.category == DbrCategory::Time {
            let (input, (time_s, time_ns)) = (be_i32, be_u32).parse(data)?;
            (
                input,
                Some(
                    UNIX_EPOCH
                        .checked_add(Duration::new(time_s as u64 + 631152000u64, time_ns))
                        .unwrap(),
                ),
            )
        } else {
            (data, None)
        };

        let (data, graphics) = match data_type.category {
            DbrCategory::Graphics | DbrCategory::Control => {
                let (data, graphics) = DbrGraphics::parse(data_type.basic_type, data)?;
                (data, Some(graphics))
            }
            _ => (data, None),
        };
        let (data, control) = if data_type.category == DbrCategory::Control {
            let (data, control) = DbrControl::parse(data_type.basic_type, data)?;
            (data, Some(control))
        } else {
            (data, None)
        };

        // Offset the read buffer to account for metadata padding
        let (data, _) = take(data_type.get_metadata_padding())(data)?;
        let value = DbrValue::decode_value(data_type.basic_type, data_count, data)?;

        Ok(match data_type.category {
            DbrCategory::Basic => Dbr::Basic(value),
            DbrCategory::Status => Dbr::Status {
                status: status.unwrap(),
                value,
            },
            DbrCategory::Time => Dbr::Time {
                status: status.unwrap(),
                timestamp: timestamp.unwrap(),
                value,
            },
            DbrCategory::Graphics => Dbr::Graphics {
                status: status.unwrap(),
                graphics: graphics.unwrap(),
                value,
            },
            DbrCategory::Control => Dbr::Control {
                status: status.unwrap(),
                graphics: graphics.unwrap(),
                control: control.unwrap(),
                value,
            },
            DbrCategory::ClassName => Dbr::ClassName(value),
        })
    }

    pub fn to_bytes(&self, max_elems: Option<NonZeroUsize>) -> (usize, Vec<u8>) {
        let mut buffer = Cursor::new(Vec::new());
        let real_count = self.write_be(&mut buffer, max_elems).unwrap();
        (real_count, buffer.into_inner())
    }

    /// Write a requested number of elements to a stream
    ///
    /// Return the actual number of elements written
    pub fn write_be<W: io::Write>(
        &self,
        writer: &mut W,
        max_elems: Option<NonZeroUsize>,
    ) -> io::Result<usize> {
        let (real_elems, data) = self.value().to_bytes(max_elems);
        // All except Basic write status/severity
        if let Some(status) = self.status() {
            writer.write_all(&status.status.to_be_bytes())?;
            writer.write_all(&status.severity.to_be_bytes())?;
        }
        match self {
            Dbr::Time { timestamp, .. } => {
                let unix_time = timestamp.duration_since(UNIX_EPOCH).unwrap();
                let time_s = unix_time.as_secs() as i32 - 631152000i32;
                let time_ns = unix_time.subsec_nanos();
                writer.write_all(&time_s.to_be_bytes())?;
                writer.write_all(&time_ns.to_be_bytes())?;
            }
            Dbr::Graphics { graphics, .. } => {
                writer.write_all(&graphics.to_bytes())?;
            }
            Dbr::Control {
                graphics, control, ..
            } => {
                writer.write_all(&graphics.to_bytes())?;
                writer.write_all(&control.to_be_bytes())?;
            }
            _ => (),
        }

        writer.write_all(&vec![0u8; self.data_type().get_metadata_padding()])?;
        writer.write_all(&data)?;
        Ok(real_elems)
    }

    /// Convert to another type of value, and a different set of metadata
    ///
    /// Anything that this does not have is given a default. That includes units and limits
    /// if the type of the value is changing, as those are not converted.
    pub fn convert_to(&self, dbr_type: DbrType) -> Result<Dbr, ErrorCondition> {
        let value = self.value().convert_to(dbr_type.basic_type)?;
        // ClassName isn't a normal form of data, so cannot be converted
        if matches!(self, Dbr::ClassName(_)) || dbr_type.category == DbrCategory::ClassName {
            return match (self, dbr_type.category) {
                (Dbr::ClassName(_), DbrCategory::ClassName) => Ok(Dbr::ClassName(value)),
                _ => Err(ErrorCondition::NoConvert),
            };
        }

        let status = self.status().unwrap_or_default();
        let same_type = self.value().get_type() == dbr_type.basic_type;
        let graphics = || match self {
            Dbr::Graphics { graphics, .. } | Dbr::Control { graphics, .. } if same_type => {
                graphics.clone()
            }
            _ => DbrGraphics::default_for(dbr_type.basic_type),
        };
        Ok(match dbr_type.category {
            DbrCategory::Basic => Dbr::Basic(value),
            DbrCategory::Status => Dbr::Status { status, value },
            DbrCategory::Time => Dbr::Time {
                status,
                timestamp: match self {
                    Dbr::Time { timestamp, .. } => *timestamp,
                    _ => SystemTime::now(),
                },
                value,
            },
            DbrCategory::Graphics => Dbr::Graphics {
                status,
                graphics: graphics(),
                value,
            },
            DbrCategory::Control => Dbr::Control {
                status,
                graphics: graphics(),
                control: match self {
                    Dbr::Control { control, .. } if same_type => control.clone(),
                    _ => DbrControl::default_for(dbr_type.basic_type),
                },
                value,
            },
            DbrCategory::ClassName => unreachable!("handled above"),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::vec;

    use super::*;

    #[test]
    fn single_or_vec() {
        let v: DbrValue = vec![500i32].into();
        assert!(v.convert_to(DbrBasicType::Int).is_ok());
        assert!(v.convert_to(DbrBasicType::Char).is_err());
        assert_eq!(v.to_bytes(None).1, vec![0x00, 0x00, 0x01, 0xF4]);
        assert_eq!(
            v.convert_to(DbrBasicType::Int).unwrap().to_bytes(None).1,
            vec![0x01, 0xF4]
        );

        let data = vec![500.23f32, 12.7f32];
        let v: DbrValue = data.clone().into();
        assert_eq!(v.get_count(), 2);
        assert_eq!(
            v.to_bytes(None).1,
            data.iter()
                .flat_map(|v| v.to_be_bytes())
                .collect::<Vec<u8>>()
        );
        assert_eq!(
            v.to_bytes(NonZeroUsize::new(1)).1,
            data.iter()
                .take(1)
                .flat_map(|v| v.to_be_bytes())
                .collect::<Vec<u8>>()
        );
        // Try converting this to an int with truncation
        let v = v.convert_to(DbrBasicType::Int).unwrap();
        assert_eq!(v.to_bytes(None).1, vec![0x01, 0xf4, 0x00, 0x0c]);

        assert_eq!(
            DbrValue::Float(vec![455.9f32])
                .convert_to(DbrBasicType::Long)
                .unwrap()
                .to_bytes(NonZeroUsize::new(5))
                .1,
            vec![0x00, 0x00, 0x01, 0xc7]
        );
    }

    #[test]
    fn encode_dbr() {
        let example_packet = [
            0x0, 0x0, 0x0, 0x0, 0x42, 0x32, 0x19, 0x99, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2a,
        ];
        let dbr = Dbr::Time {
            status: Status::default(),
            timestamp: SystemTime::UNIX_EPOCH
                .checked_add(Duration::from_secs(1741731609))
                .unwrap(),
            value: vec![42i32].into(),
        };

        let (_size, out_data) = dbr
            .convert_to(DbrType {
                basic_type: DbrBasicType::Long,
                category: DbrCategory::Time,
            })
            .unwrap()
            .to_bytes(None);
        assert_eq!(out_data.len(), example_packet.len());
        assert_eq!(out_data, example_packet);
    }

    /// A string PV gives a `String`, as well as the `Char` arrays that are used for long ones
    #[test]
    fn test_string_from_string_value() {
        let value = DbrValue::String(vec!["first".to_string(), "second".to_string()]);
        assert_eq!(String::try_from(&value).unwrap(), "first");
        assert_eq!(String::try_from(value).unwrap(), "first");
        assert!(String::try_from(DbrValue::String(vec![])).is_err());
    }

    #[test]
    fn test_string_to_char() {
        let test_string = "a test string".to_string();
        let s = DbrValue::String(vec![test_string.clone()]);
        let as_char = s.convert_to(DbrBasicType::Char).unwrap();
        let re_s = as_char.convert_to(DbrBasicType::String).unwrap();

        assert_eq!(s, re_s);
    }

    #[test]
    fn string_lengths() {
        // The last of the 40 bytes is always null, and characters are never cut in half
        for (text, expected) in [
            ("x".repeat(39), "x".repeat(39)),
            ("x".repeat(41), "x".repeat(39)),
            ("x".repeat(38) + "é", "x".repeat(38)),
            ("x".repeat(37) + "é", "x".repeat(37) + "é"),
        ] {
            let (count, bytes) = DbrValue::String(vec![text]).to_bytes(None);
            assert_eq!((count, bytes.len()), (1, 40));
            assert_eq!(bytes[expected.len()..], vec![0; 40 - expected.len()]);
            assert_eq!(bytes[..expected.len()], *expected.as_bytes());
        }
    }

    #[test]
    fn numbers_convert_to_strings() {
        let cases: [(DbrValue, &[&str]); 5] = [
            (vec![7i16, -8].into(), &["7", "-8"]),
            (i32::MIN.into(), &["-2147483648"]),
            // The shortest text that reads back as the same number
            (vec![0.1f32, 2.0].into(), &["0.1", "2"]),
            (
                vec![2.5, -0.1, 1e10].into(),
                &["2.5", "-0.1", "10000000000"],
            ),
            // These have hundreds of digits, and would not fit
            (vec![1e300, -1.5e-300].into(), &["1e300", "-1.5e-300"]),
        ];
        for (value, expected) in cases {
            let text = value.convert_to(DbrBasicType::String).unwrap();
            let expected = expected.iter().map(|s| s.to_string()).collect();
            assert_eq!(text, DbrValue::String(expected));
        }

        // Whatever the number, all of the text is sent
        for value in [f64::MIN, f64::MAX, f64::MIN_POSITIVE, -5e-324, -1.0 / 3.0e9] {
            let text = DbrValue::from(value)
                .convert_to(DbrBasicType::String)
                .unwrap();
            let (_, bytes) = text.to_bytes(None);
            let sent = string_from_fixed_length_bytes(&bytes);
            assert_eq!(sent.parse::<f64>().unwrap(), value, "{sent}");
        }
    }

    #[test]
    fn string_array_counts() {
        let value = DbrValue::String(vec!["one".into(), "two".into(), "three".into()]);
        let (_, all) = value.to_bytes(None);
        assert_eq!(all.len(), 120);
        for (asked, sent) in [(1, 1), (2, 2), (3, 3), (4, 3)] {
            let (count, bytes) = value.to_bytes(NonZeroUsize::new(asked));
            assert_eq!((count, bytes.as_slice()), (sent, &all[..40 * sent]));
        }
    }

    #[test]
    fn test_string_to_char_by_parsing() {
        // Unlike convert_to, this reads each string as a number
        let numbers = DbrValue::String(vec!["42".to_string(), "-1".to_string()]);
        assert_eq!(
            numbers.parse_into(DbrBasicType::Char).unwrap(),
            DbrValue::Char(vec![42, -1])
        );

        for bad in ["some test", "128", ""] {
            let not_a_char = DbrValue::String(vec![bad.to_string()]);
            assert!(matches!(
                not_a_char.parse_into(DbrBasicType::Char),
                Err(DbrParseError::CannotParse(s)) if s == bad
            ));
        }
    }

    #[test]
    fn test_dbr_string_conversions() {
        assert_eq!(
            DbrType::new(DbrBasicType::Int, DbrCategory::Basic),
            "INT".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Int, DbrCategory::Status),
            "DBR_STS_INT".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Int, DbrCategory::Time),
            "TIME_INT".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Int, DbrCategory::Graphics),
            "DBR_GR_INT".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Int, DbrCategory::Control),
            "DBR_CTRL_INT".parse().unwrap()
        );

        assert_eq!(
            DbrType::new(DbrBasicType::Int, DbrCategory::Basic),
            "INT".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::String, DbrCategory::Graphics),
            "GR_STRING".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Int, DbrCategory::Basic),
            "SHORT".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Float, DbrCategory::Basic),
            "FLOAT".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Long, DbrCategory::Basic),
            "LONG".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Enum, DbrCategory::Basic),
            "ENUM".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Char, DbrCategory::Basic),
            "CHAR".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::Double, DbrCategory::Basic),
            "DOUBLE".parse().unwrap()
        );
        assert_eq!(
            DbrType::new(DbrBasicType::String, DbrCategory::ClassName),
            "DBR_CLASS_NAME".parse().unwrap()
        );
        assert!("DBR_CLASS_INT".parse::<DbrType>().is_err());
    }

    /// Test the bytes of a numeric type against its structures in EPICS's `db_access.h`
    ///
    /// The fields have the same order in all of them, but only the floating point ones have
    /// a precision, which is followed by padding. `offsets` are where the value starts in
    /// the `GR` and `CTRL` structures, as given by `dbr_value_offset`.
    macro_rules! test_numeric_layout {
        ($name:ident, $variant:ident, $typ:ty, [$($precision:ident: $bytes:expr)?], $offsets:expr) => {
            #[test]
            fn $name() {
                // `Char` has unsigned limits, but signed values with the same bytes
                let number = |n: i8| (n as $typ).to_be_bytes();
                let status = Status {
                    status: 3,
                    severity: 2,
                };
                let graphics = DbrGraphics::$variant {
                    units: "degrees".to_string(),
                    limits: Limits {
                        display_limits: (-10i8 as $typ, 10 as $typ),
                        alarm_limits: (-8i8 as $typ, 8 as $typ),
                        warning_limits: (-6i8 as $typ, 6 as $typ),
                    },
                    $($precision: 4,)?
                };
                let control = DbrControl::$variant(-9i8 as $typ, 9 as $typ);
                let value = DbrValue::$variant(vec![1i8 as _, 2i8 as _]);

                let mut gr = vec![0, 3, 0, 2];
                $(gr.extend::<[u8; 4]>($bytes);)?
                gr.extend(b"degrees\0");
                // Upper and lower display, upper alarm, upper and lower warning, lower alarm
                gr.extend([10, -10, 8, 6, -6, -8].into_iter().flat_map(number));
                let mut ctrl = gr.clone();
                // Upper and lower control
                ctrl.extend([9, -9].into_iter().flat_map(number));

                let dbrs = [
                    Dbr::Graphics {
                        status,
                        graphics: graphics.clone(),
                        value: value.clone(),
                    },
                    Dbr::Control {
                        status,
                        graphics,
                        control,
                        value,
                    },
                ];
                for ((dbr, mut expected), offset) in dbrs.iter().zip([gr, ctrl]).zip($offsets) {
                    // Only Char has padding here, as everything else is already aligned
                    let padding = if size_of::<$typ>() == 1 { 1 } else { 0 };
                    assert_eq!(expected.len() + padding, offset);
                    expected.resize(offset, 0);
                    expected.extend([1, 2].into_iter().flat_map(number));
                    assert_eq!(dbr.to_bytes(None), (2, expected), "{:?}", dbr.data_type());
                }
            }
        };
    }
    test_numeric_layout!(char_metadata_layout, Char, u8, [], [19, 21]);
    test_numeric_layout!(int_metadata_layout, Int, i16, [], [24, 28]);
    test_numeric_layout!(long_metadata_layout, Long, i32, [], [36, 44]);
    test_numeric_layout!(float_metadata_layout, Float, f32, [precision: [0, 4, 0, 0]], [40, 48]);
    test_numeric_layout!(double_metadata_layout, Double, f64, [precision: [0, 4, 0, 0]], [64, 80]);

    /// One of every combination of type and category, without any default values
    fn every_dbr() -> Vec<Dbr> {
        fn limits<T: Bounded + ToBytes + From<i8>>() -> Limits<T> {
            Limits {
                display_limits: ((-10).into(), 10.into()),
                alarm_limits: ((-8).into(), 8.into()),
                warning_limits: ((-6).into(), 6.into()),
            }
        }
        let units = "mm".to_string();
        let choices = vec!["Off".to_string(), "On".to_string()];
        let types = [
            (
                DbrValue::String(vec!["one".to_string(), "two".to_string()]),
                DbrGraphics::String,
                DbrControl::String,
            ),
            (
                DbrValue::Enum(1),
                DbrGraphics::Enum { choices },
                DbrControl::Enum,
            ),
            (
                DbrValue::Char(vec![1, 2]),
                DbrGraphics::Char {
                    units: units.clone(),
                    limits: Limits {
                        display_limits: (1, 250),
                        alarm_limits: (2, 240),
                        warning_limits: (3, 230),
                    },
                },
                DbrControl::Char(4, 220),
            ),
            (
                DbrValue::Int(vec![1, 2]),
                DbrGraphics::Int {
                    units: units.clone(),
                    limits: limits(),
                },
                DbrControl::Int(-9, 9),
            ),
            (
                DbrValue::Long(vec![1, 2]),
                DbrGraphics::Long {
                    units: units.clone(),
                    limits: limits(),
                },
                DbrControl::Long(-9, 9),
            ),
            (
                DbrValue::Float(vec![1.5, 2.5]),
                DbrGraphics::Float {
                    units: units.clone(),
                    limits: limits(),
                    precision: 4,
                },
                DbrControl::Float(-9.0, 9.0),
            ),
            (
                DbrValue::Double(vec![1.5, 2.5]),
                DbrGraphics::Double {
                    units,
                    limits: limits(),
                    precision: 4,
                },
                DbrControl::Double(-9.0, 9.0),
            ),
        ];
        let status = Status {
            status: 3,
            severity: 2,
        };
        let mut dbrs = vec![Dbr::ClassName(DbrValue::String(vec!["ao".to_string()]))];
        for (value, graphics, control) in types {
            dbrs.push(Dbr::Basic(value.clone()));
            dbrs.push(Dbr::Status {
                status,
                value: value.clone(),
            });
            dbrs.push(Dbr::Time {
                status,
                timestamp: UNIX_EPOCH + Duration::new(1741731609, 123456789),
                value: value.clone(),
            });
            dbrs.push(Dbr::Graphics {
                status,
                graphics: graphics.clone(),
                value: value.clone(),
            });
            dbrs.push(Dbr::Control {
                status,
                graphics,
                control,
                value,
            });
        }
        dbrs
    }

    #[test]
    fn every_type_round_trips() {
        // From `dbr_size` in EPICS, which is for a single value
        let sizes = [
            40, 2, 4, 2, 1, 4, 8, // Basic
            44, 6, 8, 6, 6, 8, 16, // Status
            52, 16, 16, 16, 16, 16, 24, // Time
            44, 26, 44, 424, 20, 40, 72, // Graphics
            44, 30, 52, 424, 22, 48, 88, // Control
        ];
        let mut seen = Vec::new();
        for dbr in every_dbr() {
            let kind = dbr.data_type();
            let code: u16 = kind.into();
            let (count, bytes) = dbr.to_bytes(None);
            if kind != DBR_CLASS_NAME {
                let one = dbr.value().to_bytes(None).1.len() / count;
                assert_eq!(
                    bytes.len() - one * (count - 1),
                    sizes[code as usize],
                    "{kind:?}"
                );
            }
            assert_eq!(Dbr::from_bytes(kind, count, &bytes).unwrap(), dbr);
            seen.push(code);
        }
        seen.sort();
        assert_eq!(seen, (0..35).chain([38]).collect::<Vec<_>>());
    }

    #[test]
    fn every_type_converts_to_every_category() {
        for dbr in every_dbr() {
            for category in 0..5 {
                let kind = DbrType::new(dbr.value().get_type(), category.try_into().unwrap());
                match dbr.convert_to(kind) {
                    Ok(new) => {
                        assert_eq!(new.data_type(), kind);
                        assert_eq!(new.value(), dbr.value());
                        if kind == dbr.data_type() {
                            assert_eq!(new, dbr);
                        }
                    }
                    Err(e) => assert_eq!(dbr.data_type(), DBR_CLASS_NAME, "{kind:?}: {e}"),
                }
            }
        }
    }

    /// CA's `Char` is unsigned, although the values are kept as `i8`
    #[test]
    fn default_char_limits_are_unsigned() {
        let kind = DbrType::new(DbrBasicType::Char, DbrCategory::Control);
        let dbr = Dbr::Basic(1i8.into()).convert_to(kind).unwrap();
        let (_, bytes) = dbr.to_bytes(None);
        // After the status and units: upper and lower display, upper alarm, upper and lower
        // warning, lower alarm, then upper and lower control
        assert_eq!(bytes[12..20], [255, 0, 255, 255, 0, 0, 255, 0]);
    }

    #[test]
    fn enum_metadata_layout() {
        let encode = |choices: Vec<String>| {
            let graphics = DbrGraphics::Enum { choices };
            graphics.to_bytes()
        };
        assert_eq!(encode(Vec::new()), [0; 2 + 16 * 26]);

        let mut expected = vec![0u8; 2 + 16 * 26];
        expected[1] = 2;
        expected[2..5].copy_from_slice(b"Off");
        // The last byte is always null
        expected[28..28 + 25].fill(b'x');
        assert_eq!(encode(vec!["Off".to_string(), "x".repeat(40)]), expected);

        // Any that do not fit are left out
        let too_many = encode(vec!["x".to_string(); 20]);
        assert_eq!((too_many.len(), too_many[1]), (2 + 16 * 26, 16));
    }

    /// Servers can send anything here, so it must not panic
    #[test]
    fn invalid_metadata() {
        for dbr in every_dbr() {
            let (count, bytes) = dbr.to_bytes(None);
            for length in 0..bytes.len() {
                let _ = Dbr::from_bytes(dbr.data_type(), count, &bytes[..length]);
            }
        }
        for count in [-1i16, 17, i16::MAX] {
            let mut bytes = vec![0u8; 424];
            bytes[4..6].copy_from_slice(&count.to_be_bytes());
            let dbr = Dbr::from_bytes("GR_ENUM".parse().unwrap(), 1, &bytes).unwrap();
            let Dbr::Graphics {
                graphics: DbrGraphics::Enum { choices },
                ..
            } = dbr
            else {
                panic!("Not an enum: {dbr:?}");
            };
            assert!(choices.len() <= MAX_ENUM_STATES);
        }
    }
}
