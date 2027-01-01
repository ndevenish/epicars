//! Conversions between CA's [`DbrValue`] and the neutral [`Value`].
//!
//! Every [`DbrValue`] has a neutral form, but not the reverse, because CA has no structures or
//! unions.
//!
//! ## Types that CA does not have
//!
//! These are sent in the same way as by an IOC, except for `bool` and text, which it does not have
//! as such:
//!
//! | Neutral | CA |
//! |---|---|
//! | `bool` | `Char`, 0 or 1 |
//! | `i8`, `u8` | `Char` |
//! | `i16` | `Int` |
//! | `u16`, `i32` | `Long` |
//! | `u32`, `i64`, `u64` | `Double` |
//! | one `String` | `Char` array, so that it can be any length |
//! | array of `String` | `String` array, of up to 39 bytes each |
//! | `enum_t` structure | `Enum` |
//!
//! Every `u32` is exact as a `Double`, but 64-bit integers over 2⁵³ are rounded. Reading one as a
//! string gives all of its digits.
//!
//! ## Bytes
//!
//! CA's `Char` is an unsigned byte, and is used for `i8`, `u8` and text. Only the type of the PV says
//! which it is, so convert directly from a [`Value`] to the type that a client asked for, and not by
//! way of a `Char`. For example, 65 as a string is `"65"` if it is a number, but `"A"` if it is text.
//!
//! ## Enums
//!
//! An enum is the same structure as in PVA, `enum_t`, with an `index` and `choices`. CA only sends
//! the choices as metadata, so they are empty when converting from a [`DbrValue`].

use crate::dbr::{
    Dbr, DbrBasicType, DbrCategory, DbrControl, DbrGraphics, DbrType, DbrValue, Status,
    number_to_text, text_from_chars,
};
use crate::messages::ErrorCondition;
use crate::value::meta::{Alarm, AlarmSeverity, Control, Display, Meta, TimeStamp};
use crate::value::{Scalar, ScalarArray, ScalarType, Snapshot, Structure, Value};

/// Why a [`Value`] could not be expressed as a [`DbrValue`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DbrConversionError {
    /// CA transfers flat arrays of primitives and nothing else.
    #[error("CA has no representation for a {0}")]
    Unrepresentable(&'static str),
}

/// The type identifier of PVA's structure for an enum
const ENUM_ID: &str = "enum_t";

/// An enum without the names of its choices, which a [`DbrValue`] does not have
fn enum_value(index: u16) -> Value {
    Structure::with_id(ENUM_ID)
        .with("index", i32::from(index))
        .with("choices", Vec::<String>::new())
        .into()
}

/// The index of an enum that CA can send, or `None` for any other structure
fn enum_index(structure: &Structure) -> Option<u16> {
    if structure.id() != Some(ENUM_ID) {
        return None;
    }
    let index = i32::try_from(structure.get("index")?).ok()?;
    index.try_into().ok()
}

impl From<DbrValue> for Value {
    fn from(value: DbrValue) -> Value {
        match value {
            DbrValue::Enum(v) => enum_value(v),
            DbrValue::String(v) => Value::ScalarArray(ScalarArray::String(v)),
            DbrValue::Char(v) => Value::ScalarArray(ScalarArray::Byte(v)),
            DbrValue::Int(v) => Value::ScalarArray(ScalarArray::Short(v)),
            DbrValue::Long(v) => Value::ScalarArray(ScalarArray::Int(v)),
            DbrValue::Float(v) => Value::ScalarArray(ScalarArray::Float(v)),
            DbrValue::Double(v) => Value::ScalarArray(ScalarArray::Double(v)),
        }
    }
}

impl From<&DbrValue> for Value {
    fn from(value: &DbrValue) -> Value {
        Value::from(value.clone())
    }
}

impl TryFrom<&Value> for DbrValue {
    type Error = DbrConversionError;

    fn try_from(value: &Value) -> Result<DbrValue, DbrConversionError> {
        let kind = value.ca_basic_type()?;
        Ok(match value {
            Value::Scalar(Scalar::String(text)) => Some(text.as_str().into()),
            Value::Scalar(scalar) => array_to_dbr(&scalar.to_array(), kind),
            Value::ScalarArray(array) => array_to_dbr(array, kind),
            Value::Structure(structure) => enum_index(structure).map(DbrValue::Enum),
            _ => None,
        }
        .expect("every value fits in its own CA type"))
    }
}

impl TryFrom<Value> for DbrValue {
    type Error = DbrConversionError;

    fn try_from(value: Value) -> Result<DbrValue, DbrConversionError> {
        DbrValue::try_from(&value)
    }
}

impl Value {
    /// Which CA basic type this value would encode as, without encoding it.
    ///
    /// This is the native type that CA clients are told for a PV with this value.
    pub fn ca_basic_type(&self) -> Result<DbrBasicType, DbrConversionError> {
        let element_type = match self {
            Value::Scalar(Scalar::String(_)) => return Ok(DbrBasicType::Char),
            Value::Scalar(scalar) => scalar.scalar_type(),
            Value::ScalarArray(array) => array.element_type(),
            Value::Structure(structure) if enum_index(structure).is_some() => {
                return Ok(DbrBasicType::Enum);
            }
            Value::Structure(_) => return Err(DbrConversionError::Unrepresentable("structure")),
            Value::StructureArray(_) => {
                return Err(DbrConversionError::Unrepresentable("structure array"));
            }
            Value::Union(_) => return Err(DbrConversionError::Unrepresentable("union")),
            Value::VariantUnion(_) => {
                return Err(DbrConversionError::Unrepresentable("variant union"));
            }
        };
        Ok(match element_type {
            ScalarType::Bool | ScalarType::Byte | ScalarType::UByte => DbrBasicType::Char,
            ScalarType::Short => DbrBasicType::Int,
            ScalarType::UShort | ScalarType::Int => DbrBasicType::Long,
            ScalarType::Float => DbrBasicType::Float,
            ScalarType::UInt | ScalarType::Long | ScalarType::ULong | ScalarType::Double => {
                DbrBasicType::Double
            }
            ScalarType::String => DbrBasicType::String,
        })
    }

    /// The EPICS record type that could hold this, to tell CA clients
    pub(crate) fn default_record_type(&self) -> &'static str {
        let element_type = self.scalar_type();
        let is_float = matches!(element_type, Some(ScalarType::Float | ScalarType::Double));
        match self {
            Value::Scalar(Scalar::Bool(_)) => "bo",
            Value::Scalar(Scalar::String(_)) => "waveform",
            Value::Scalar(_) if is_float => "ao",
            Value::Scalar(_) => "longout",
            Value::ScalarArray(_) if is_float => "aao",
            Value::Structure(structure) if enum_index(structure).is_some() => "mbbo",
            _ => "waveform",
        }
    }

    /// Convert to the type that a CA client asked for
    ///
    /// Text that is sent as bytes is padded with nulls to at least `text_length`.
    fn to_ca(&self, kind: DbrBasicType, text_length: usize) -> Result<DbrValue, ErrorCondition> {
        let array = match self {
            Value::Scalar(Scalar::String(text)) if kind == DbrBasicType::String => {
                return Ok(DbrValue::String(vec![text.clone()]));
            }
            Value::Scalar(Scalar::String(text)) => {
                let mut bytes = DbrValue::from(text.as_str());
                if bytes.get_count() < text_length {
                    let _ = bytes.resize(text_length);
                }
                return bytes.convert_to(kind);
            }
            Value::Scalar(scalar) => &scalar.to_array(),
            Value::ScalarArray(array) => array,
            _ => {
                let native = DbrValue::try_from(self).map_err(|_| ErrorCondition::NoConvert)?;
                return native.convert_to(kind);
            }
        };
        match array {
            ScalarArray::String(items) => DbrValue::String(items.clone()).convert_to(kind),
            _ => array_to_dbr(array, kind).ok_or(ErrorCondition::NoConvert),
        }
    }

    /// Convert something that a CA client wrote into the type of this value, which it replaces
    ///
    /// Fails if it does not fit, such as several numbers for a single one, or bytes for text that
    /// are not UTF-8.
    pub(crate) fn replacement_from_ca(&self, written: &DbrValue) -> Result<Value, ErrorCondition> {
        self.converted_from_ca(written)
            .ok_or(ErrorCondition::NoConvert)
    }

    fn converted_from_ca(&self, written: &DbrValue) -> Option<Value> {
        Some(match self {
            Value::Scalar(Scalar::String(_)) => text_from_dbr(written)?.into(),
            Value::Scalar(scalar) => {
                let array = array_from_dbr(scalar.scalar_type(), written)?;
                Value::Scalar(array.into_single()?)
            }
            Value::ScalarArray(array) => array_from_dbr(array.element_type(), written)?.into(),
            Value::Structure(structure) => {
                enum_index(structure)?;
                let DbrValue::Enum(index) = written else {
                    return None;
                };
                let mut structure = structure.clone();
                structure.insert("index", i32::from(*index));
                structure.into()
            }
            _ => return None,
        })
    }
}

/// Convert every number, unless one does not fit
fn cast<T: num_traits::NumCast + Copy, U: num_traits::NumCast>(numbers: &[T]) -> Option<Vec<U>> {
    numbers
        .iter()
        .map(|n| num_traits::NumCast::from(*n))
        .collect()
}

/// Convert numbers to any CA type, or strings to strings. `None` if one does not fit
fn array_to_dbr(array: &ScalarArray, kind: DbrBasicType) -> Option<DbrValue> {
    fn numbers<T>(items: &[T], kind: DbrBasicType) -> Option<DbrValue>
    where
        T: num_traits::NumCast + Copy + std::fmt::Display + std::fmt::LowerExp,
    {
        Some(match kind {
            // This has no sign, but clients that expect one will see the same bytes as -1
            DbrBasicType::Char => DbrValue::Char(
                items
                    .iter()
                    .map(|n| n.to_i8().or_else(|| n.to_u8().map(|n| n as i8)))
                    .collect::<Option<_>>()?,
            ),
            DbrBasicType::Int => DbrValue::Int(cast(items)?),
            DbrBasicType::Long => DbrValue::Long(cast(items)?),
            DbrBasicType::Float => DbrValue::Float(cast(items)?),
            DbrBasicType::Double => DbrValue::Double(cast(items)?),
            DbrBasicType::String => DbrValue::String(items.iter().map(number_to_text).collect()),
            DbrBasicType::Enum => return None,
        })
    }
    match array {
        ScalarArray::Bool(v) => numbers(&v.iter().map(|b| u8::from(*b)).collect::<Vec<_>>(), kind),
        ScalarArray::Byte(v) => numbers(v, kind),
        ScalarArray::UByte(v) => numbers(v, kind),
        ScalarArray::Short(v) => numbers(v, kind),
        ScalarArray::UShort(v) => numbers(v, kind),
        ScalarArray::Int(v) => numbers(v, kind),
        ScalarArray::UInt(v) => numbers(v, kind),
        ScalarArray::Long(v) => numbers(v, kind),
        ScalarArray::ULong(v) => numbers(v, kind),
        ScalarArray::Float(v) => numbers(v, kind),
        ScalarArray::Double(v) => numbers(v, kind),
        ScalarArray::String(v) if kind == DbrBasicType::String => Some(DbrValue::String(v.clone())),
        ScalarArray::String(_) => None,
    }
}

/// Get a single piece of text from strings, UTF-8 bytes, or a number
fn text_from_dbr(written: &DbrValue) -> Option<String> {
    let mut items = match written {
        DbrValue::Char(bytes) => return text_from_chars(bytes),
        _ => strings_from_dbr(written)?,
    };
    // There is only room for one, so do not pick one or join them
    if items.len() > 1 { None } else { items.pop() }
}

fn strings_from_dbr(written: &DbrValue) -> Option<Vec<String>> {
    match written.convert_to(DbrBasicType::String).ok()? {
        DbrValue::String(items) => Some(items),
        _ => None,
    }
}

/// Convert to an array of any type, or `None` if that is not possible for every item
fn array_from_dbr(element_type: ScalarType, written: &DbrValue) -> Option<ScalarArray> {
    fn numbers<T: num_traits::NumCast + std::str::FromStr>(written: &DbrValue) -> Option<Vec<T>> {
        match written {
            DbrValue::String(items) => items.iter().map(|s| s.parse().ok()).collect(),
            DbrValue::Enum(index) => cast(&[*index]),
            // CA's Char is unsigned
            DbrValue::Char(v) => v
                .iter()
                .map(|n| num_traits::NumCast::from(*n as u8))
                .collect(),
            DbrValue::Int(v) => cast(v),
            DbrValue::Long(v) => cast(v),
            DbrValue::Float(v) => cast(v),
            DbrValue::Double(v) => cast(v),
        }
    }
    Some(match (element_type, written) {
        (ScalarType::Bool, _) => {
            let numbers = numbers::<f64>(written)?;
            ScalarArray::Bool(numbers.into_iter().map(|n| n != 0.0).collect())
        }
        // These are the same bytes, whatever the sign
        (ScalarType::Byte, DbrValue::Char(bytes)) => ScalarArray::Byte(bytes.clone()),
        (ScalarType::Byte, _) => ScalarArray::Byte(numbers(written)?),
        (ScalarType::UByte, _) => ScalarArray::UByte(numbers(written)?),
        (ScalarType::Short, _) => ScalarArray::Short(numbers(written)?),
        (ScalarType::UShort, _) => ScalarArray::UShort(numbers(written)?),
        (ScalarType::Int, _) => ScalarArray::Int(numbers(written)?),
        (ScalarType::UInt, _) => ScalarArray::UInt(numbers(written)?),
        (ScalarType::Long, _) => ScalarArray::Long(numbers(written)?),
        (ScalarType::ULong, _) => ScalarArray::ULong(numbers(written)?),
        (ScalarType::Float, _) => ScalarArray::Float(numbers(written)?),
        (ScalarType::Double, _) => ScalarArray::Double(numbers(written)?),
        (ScalarType::String, _) => ScalarArray::String(strings_from_dbr(written)?),
    })
}

/// Conversions between CA's [`Status`] pair and the neutral [`Alarm`].
///
/// CA has no `message` field, so that is always empty coming from CA and dropped going
/// back. A CA `severity` outside the five defined values - which would be a protocol
/// violation - clamps to [`AlarmSeverity::Undefined`], and a `status` outside `i16`
/// range - which only pvAccess could produce - saturates on the way back.
impl From<Status> for Alarm {
    fn from(status: Status) -> Alarm {
        Alarm {
            severity: AlarmSeverity::try_from(i32::from(status.severity))
                .unwrap_or(AlarmSeverity::Undefined),
            status: status.status.into(),
            message: String::new(),
        }
    }
}

impl From<&Alarm> for Status {
    fn from(alarm: &Alarm) -> Status {
        Status {
            status: alarm
                .status
                .clamp(i16::MIN.into(), i16::MAX.into())
                .try_into()
                .expect("clamped to i16 range"),
            severity: i32::from(alarm.severity) as i16,
        }
    }
}

impl Dbr {
    /// Get the neutral value and metadata that a DBR is carrying.
    ///
    /// Total: every category has a neutral form. The alarm and warning limits of
    /// `Graphics` and `Control`, and the choices of an enum, are lost, because [`Meta`] has
    /// nowhere to put them yet.
    ///
    /// [`Dbr::ClassName`] is a CA-only RPC riding the value channel rather than a value,
    /// so it produces a bare string with no metadata. Plan item 3.4 replaces it with an
    /// explicit `record_type()` on the provider trait.
    pub fn to_snapshot(&self) -> Snapshot {
        let value = Value::from(self.value());
        let meta = match self {
            Dbr::Basic(_) | Dbr::ClassName(_) => Meta::new(),
            Dbr::Status { status, .. } => Meta::new().with_alarm(Alarm::from(*status)),
            Dbr::Time {
                status, timestamp, ..
            } => Meta::new()
                .with_alarm(Alarm::from(*status))
                .with_timestamp(TimeStamp::from(*timestamp)),
            Dbr::Graphics {
                status, graphics, ..
            } => Meta {
                alarm: Some(Alarm::from(*status)),
                display: graphics.to_display(),
                ..Meta::new()
            },
            Dbr::Control {
                status,
                graphics,
                control,
                ..
            } => Meta {
                alarm: Some(Alarm::from(*status)),
                display: graphics.to_display(),
                control: control.to_control(),
                ..Meta::new()
            },
        };
        Snapshot::new(value, meta)
    }

    /// Project a snapshot onto a DBR of the requested category.
    ///
    /// Partial, because the neutral model is wider than CA: the value may be
    /// unrepresentable, per [`DbrValue::try_from`].
    ///
    /// Metadata the category needs but the snapshot does not carry is filled in with the same
    /// defaults [`Dbr::convert_to`] uses: no alarm, the current time, no units, and limits
    /// of the full range of the type.
    pub fn from_snapshot(
        category: DbrCategory,
        snapshot: &Snapshot,
    ) -> Result<Dbr, DbrConversionError> {
        let value = DbrValue::try_from(&snapshot.value)?;
        Ok(Dbr::with_meta(category, value, &snapshot.meta))
    }

    /// Convert a snapshot to the type that a client asked for
    ///
    /// Unlike using [`Dbr::from_snapshot`] and then [`Dbr::convert_to`], this can tell apart the
    /// types that CA does not have, such as text and numbers that are both sent as bytes.
    pub(crate) fn from_snapshot_as(
        kind: DbrType,
        snapshot: &Snapshot,
    ) -> Result<Dbr, ErrorCondition> {
        if kind.category == DbrCategory::ClassName {
            return Err(ErrorCondition::NoConvert);
        }
        let value = snapshot
            .value
            .to_ca(kind.basic_type, snapshot.ca_text_length)?;
        Ok(Dbr::with_meta(kind.category, value, &snapshot.meta))
    }

    /// Add whichever metadata belongs to a category
    fn with_meta(category: DbrCategory, value: DbrValue, meta: &Meta) -> Dbr {
        let status = meta.alarm.as_ref().map(Status::from).unwrap_or_default();
        let kind = value.get_type();
        let graphics = || {
            DbrGraphics::from_display(kind, meta.display.as_ref().unwrap_or(&Display::default()))
        };
        match category {
            DbrCategory::Basic => Dbr::Basic(value),
            DbrCategory::Status => Dbr::Status { status, value },
            DbrCategory::Time => Dbr::Time {
                status,
                timestamp: meta
                    .timestamp
                    .map(|t| t.time)
                    .unwrap_or_else(std::time::SystemTime::now),
                value,
            },
            DbrCategory::ClassName => Dbr::ClassName(value),
            DbrCategory::Graphics => Dbr::Graphics {
                status,
                graphics: graphics(),
                value,
            },
            DbrCategory::Control => Dbr::Control {
                status,
                graphics: graphics(),
                control: DbrControl::from_control(
                    kind,
                    meta.control.as_ref().unwrap_or(&Control::default()),
                ),
                value,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dbr::DbrType;
    use crate::value::meta::EPICS_EPOCH_OFFSET;
    use crate::value::{Structure, UnionField, UnionValue};
    use std::time::{Duration, UNIX_EPOCH};

    /// Every `DbrValue` variant survives the trip through `Value` unchanged.
    #[test]
    fn round_trip_every_dbrvalue_variant() {
        let originals = [
            DbrValue::Enum(3),
            DbrValue::Enum(u16::MAX),
            DbrValue::String(vec!["one".to_string(), "two".to_string()]),
            DbrValue::String(vec![]),
            DbrValue::Char(vec![-1, 0, 127]),
            DbrValue::Char(vec![]),
            DbrValue::Int(vec![i16::MIN, 0, i16::MAX]),
            DbrValue::Long(vec![i32::MIN, 0, i32::MAX]),
            DbrValue::Float(vec![-1.5, 0.0, f32::MAX]),
            DbrValue::Double(vec![-1.5, 0.0, f64::MAX]),
        ];
        for original in originals {
            let neutral = Value::from(&original);
            let back = DbrValue::try_from(&neutral)
                .unwrap_or_else(|e| panic!("{original:?} did not convert back: {e}"));
            assert_eq!(back, original, "round trip changed {original:?}");
            // The type is preserved, not just the contents
            assert_eq!(back.get_type(), original.get_type());
        }
    }

    /// Which neutral type each DBR variant lands on. An enum is the same
    /// structure as in PVA, so that a `u16` is only ever a number.
    #[test]
    fn dbr_maps_onto_the_expected_neutral_types() {
        assert_eq!(
            Value::from(DbrValue::Enum(3)),
            Value::from(
                Structure::with_id("enum_t")
                    .with("index", 3i32)
                    .with("choices", Vec::<String>::new())
            )
        );
        assert_eq!(
            Value::from(DbrValue::Char(vec![1, 2])),
            Value::ScalarArray(ScalarArray::Byte(vec![1, 2]))
        );
        assert_eq!(
            Value::from(DbrValue::Int(vec![1])).scalar_type(),
            Some(ScalarType::Short)
        );
        assert_eq!(
            Value::from(DbrValue::Long(vec![1])).scalar_type(),
            Some(ScalarType::Int)
        );
        assert_eq!(
            Value::from(DbrValue::Float(vec![1.0])).scalar_type(),
            Some(ScalarType::Float)
        );
        assert_eq!(
            Value::from(DbrValue::Double(vec![1.0])).scalar_type(),
            Some(ScalarType::Double)
        );
        assert_eq!(
            Value::from(DbrValue::String(vec!["a".to_string()])).scalar_type(),
            Some(ScalarType::String)
        );

        // A u16 array is data, not an enum index
        assert_eq!(
            DbrValue::try_from(&Value::from(vec![1u16, 2])).unwrap(),
            DbrValue::Long(vec![1, 2])
        );
    }

    /// Scalars and one-element arrays are interchangeable coming back to CA.
    #[test]
    fn scalars_and_single_element_arrays_both_convert() {
        assert_eq!(
            DbrValue::try_from(&Value::from(7i32)).unwrap(),
            DbrValue::Long(vec![7])
        );
        assert_eq!(
            DbrValue::try_from(&Value::from(vec![7i32])).unwrap(),
            DbrValue::Long(vec![7])
        );
        assert_eq!(
            DbrValue::try_from(&Value::from(vec!["hello".to_string()])).unwrap(),
            DbrValue::String(vec!["hello".to_string()])
        );
        // Owned and borrowed forms agree
        assert_eq!(
            DbrValue::try_from(Value::from(1.5f64)).unwrap(),
            DbrValue::Double(vec![1.5])
        );
    }

    /// What clients see for each type, including at the limits of those that CA does not have
    #[test]
    fn every_type_is_sent_as_the_closest_one() {
        let long = |v: i32| DbrValue::Long(vec![v]);
        let double = |v: f64| DbrValue::Double(vec![v]);
        let cases: [(Value, DbrValue); 24] = [
            (true.into(), DbrValue::Char(vec![1])),
            (vec![true, false].into(), DbrValue::Char(vec![1, 0])),
            ((-1i8).into(), DbrValue::Char(vec![-1])),
            (vec![1i8].into(), DbrValue::Char(vec![1])),
            // The same byte as 200
            (200u8.into(), DbrValue::Char(vec![-56])),
            (vec![0u8, 255].into(), DbrValue::Char(vec![0, -1])),
            (1i16.into(), DbrValue::Int(vec![1])),
            (vec![1i16].into(), DbrValue::Int(vec![1])),
            (u16::MAX.into(), long(65535)),
            (vec![u16::MAX].into(), long(65535)),
            (i32::MIN.into(), long(i32::MIN)),
            (vec![1i32].into(), long(1)),
            (u32::MAX.into(), double(4294967295.0)),
            (vec![u32::MAX].into(), double(4294967295.0)),
            (1i64.into(), double(1.0)),
            (vec![i64::MIN].into(), double(i64::MIN as f64)),
            (1u64.into(), double(1.0)),
            (vec![u64::MAX].into(), double(u64::MAX as f64)),
            (1.5f32.into(), DbrValue::Float(vec![1.5])),
            (vec![f32::MAX].into(), DbrValue::Float(vec![f32::MAX])),
            (f64::MAX.into(), double(f64::MAX)),
            (vec![1.5].into(), double(1.5)),
            ("s".into(), DbrValue::Char(vec![b's' as i8])),
            (
                vec!["s".to_string()].into(),
                DbrValue::String(vec!["s".to_string()]),
            ),
        ];
        for (value, expected) in cases {
            assert_eq!(DbrValue::try_from(&value).unwrap(), expected, "{value:?}");
            assert_eq!(value.ca_basic_type().unwrap(), expected.get_type());
        }
    }

    /// Converting by way of the native type would lose the sign, digits, or that it is text
    #[test]
    fn requests_convert_from_the_real_type() {
        use DbrBasicType::{Char, Double, Int, Long, String};
        let strings = |items: &[&str]| {
            Ok(DbrValue::String(
                items.iter().map(|s| s.to_string()).collect(),
            ))
        };
        let to_ca = |value: Value, kind| value.to_ca(kind, 0).map_err(|_| ());

        assert_eq!(to_ca((-1i8).into(), Long), Ok(DbrValue::Long(vec![-1])));
        assert_eq!(to_ca(255u8.into(), Long), Ok(DbrValue::Long(vec![255])));
        assert_eq!(
            to_ca(vec![65u8, 200].into(), String),
            strings(&["65", "200"])
        );
        assert_eq!(to_ca(true.into(), String), strings(&["1"]));
        assert_eq!(to_ca("A".into(), String), strings(&["A"]));
        // More digits than an f64 has
        assert_eq!(
            to_ca(9007199254740993i64.into(), String),
            strings(&["9007199254740993"])
        );
        // These only fail if they do not fit
        assert_eq!(to_ca(7u64.into(), Int), Ok(DbrValue::Int(vec![7])));
        assert_eq!(to_ca(70000u64.into(), Int), Err(()));
        assert_eq!(to_ca(200i32.into(), Char), Ok(DbrValue::Char(vec![-56])));
        assert_eq!(to_ca(256i32.into(), Char), Err(()));

        // Text only has padding as bytes
        let padded = Value::from("A").to_ca(Char, 3).unwrap();
        assert_eq!(padded, DbrValue::Char(vec![65, 0, 0]));
        let padded = Value::from("A").to_ca(String, 3).unwrap();
        assert_eq!(Ok(padded), strings(&["A"]));
        assert!(to_ca(Structure::new().into(), Double).is_err());
    }

    /// Whatever a client writes, the value keeps its type
    #[test]
    fn writes_convert_to_the_type_of_the_value() {
        let text = |s: &str| DbrValue::String(vec![s.to_string()]);
        let two = || DbrValue::String(vec!["1".to_string(), "2".to_string()]);
        let latin1 = || DbrValue::Char(vec![0xB0u8 as i8]);
        let accepted: [(Value, DbrValue, Value); 21] = [
            (0u32.into(), 4294967295.0.into(), u32::MAX.into()),
            (0u32.into(), text("4294967295"), u32::MAX.into()),
            (
                0i64.into(),
                text("9007199254740993"),
                9007199254740993i64.into(),
            ),
            (0u64.into(), text("18446744073709551615"), u64::MAX.into()),
            (0u16.into(), DbrValue::Long(vec![65535]), u16::MAX.into()),
            // Char is unsigned, unless the value is a signed byte itself
            (0u8.into(), DbrValue::Char(vec![-1]), 255u8.into()),
            (0i8.into(), DbrValue::Char(vec![-1]), (-1i8).into()),
            (0i32.into(), DbrValue::Char(vec![-1]), 255i32.into()),
            (0i32.into(), DbrValue::Enum(3), 3i32.into()),
            (false.into(), DbrValue::Long(vec![300]), true.into()),
            (true.into(), text("0"), false.into()),
            ("".into(), text("65"), "65".into()),
            ("".into(), 65i32.into(), "65".into()),
            ("".into(), DbrValue::Char(vec![65, 0, 66]), "A".into()),
            ("".into(), DbrValue::Char(vec![]), "".into()),
            (
                vec![0u8].into(),
                DbrValue::Char(vec![65, -1]),
                vec![65u8, 255].into(),
            ),
            (vec![0u8].into(), two(), vec![1u8, 2].into()),
            (vec![0i32].into(), 7i16.into(), vec![7i32].into()),
            (
                vec!["".to_string()].into(),
                "°C".into(),
                vec!["°C".to_string()].into(),
            ),
            (
                vec!["".to_string()].into(),
                2.5.into(),
                vec!["2.5".to_string()].into(),
            ),
            (
                DbrValue::Enum(0).into(),
                DbrValue::Enum(2),
                DbrValue::Enum(2).into(),
            ),
        ];
        for (old, written, expected) in accepted {
            let new = old.replacement_from_ca(&written);
            assert_eq!(new.ok(), Some(expected), "{written:?} to {old:?}");
        }

        let refused: [(Value, DbrValue); 15] = [
            (0u8.into(), 256i32.into()),
            (0u8.into(), (-1i32).into()),
            (0i8.into(), 200i32.into()),
            (0u32.into(), (-1i32).into()),
            (0i32.into(), text("hello")),
            (0i32.into(), text("")),
            (false.into(), text("hello")),
            // Only one of these fits, so do not pick one
            (0i32.into(), DbrValue::Long(vec![1, 2])),
            (0i32.into(), DbrValue::Long(vec![])),
            ("".into(), two()),
            ("".into(), DbrValue::Long(vec![65, 66])),
            ("".into(), latin1()),
            (vec!["".to_string()].into(), latin1()),
            // The choices are not known here
            ("".into(), DbrValue::Enum(1)),
            (Structure::new().into(), 1i32.into()),
        ];
        for (old, written) in refused {
            let new = old.replacement_from_ca(&written);
            assert!(new.is_err(), "{written:?} to {old:?}: {new:?}");
        }
    }

    /// The choices are part of the value, so writing an index must not lose them
    #[test]
    fn writing_an_enum_keeps_its_choices() {
        let enumeration = |index: i32| {
            let choices = vec!["Off".to_string(), "On".to_string()];
            let value = Structure::with_id("enum_t").with("index", index);
            Value::from(value.with("choices", choices))
        };
        let new = enumeration(0).replacement_from_ca(&DbrValue::Enum(1));
        assert_eq!(new.unwrap(), enumeration(1));
        // CA has no way to send this index
        assert!(DbrValue::try_from(&enumeration(-1)).is_err());
    }

    // One negative test per rejection reason.

    #[test]
    fn structures_are_rejected() {
        let structure =
            Value::from(Structure::with_id("epics:nt/NTScalar:1.0").with("value", 1i32));
        assert_eq!(
            DbrValue::try_from(&structure),
            Err(DbrConversionError::Unrepresentable("structure"))
        );
    }

    #[test]
    fn structure_arrays_are_rejected() {
        let array = Value::StructureArray(vec![Some(Structure::new().with("x", 1i32)), None]);
        assert_eq!(
            DbrValue::try_from(&array),
            Err(DbrConversionError::Unrepresentable("structure array"))
        );
    }

    #[test]
    fn unions_are_rejected() {
        let mut union = UnionValue::new(UnionField::new().with("intValue", ScalarType::Int));
        union.select("intValue", 1i32).unwrap();
        assert_eq!(
            DbrValue::try_from(&Value::from(union)),
            Err(DbrConversionError::Unrepresentable("union"))
        );
        assert_eq!(
            DbrValue::try_from(&Value::VariantUnion(Some(Box::new(Value::from(1i32))))),
            Err(DbrConversionError::Unrepresentable("variant union"))
        );
    }

    /// `Dbr` as a projection: the three categories a provider actually produces survive
    /// a round trip through a `Snapshot` unchanged.
    #[test]
    fn basic_status_and_time_round_trip_through_a_snapshot() {
        let timestamp = UNIX_EPOCH + Duration::new(1_753_000_000, 250_000_123);
        let status = Status {
            status: 3,
            severity: 2,
        };
        let originals = [
            Dbr::Basic(DbrValue::Long(vec![42])),
            Dbr::Status {
                status,
                value: DbrValue::Double(vec![1.5, -1.5]),
            },
            Dbr::Time {
                status,
                timestamp,
                value: DbrValue::Char(vec![-1, 0, 127]),
            },
            // The remaining variants, for completeness of the value path
            Dbr::Time {
                status: Status::default(),
                timestamp,
                value: DbrValue::Enum(7),
            },
            Dbr::ClassName(DbrValue::String(vec!["longout".to_string()])),
        ];

        for original in originals {
            let snapshot = original.to_snapshot();
            let back = Dbr::from_snapshot(original.data_type().category, &snapshot).unwrap();

            assert_eq!(back.value(), original.value(), "value changed");
            assert_eq!(back.data_type(), original.data_type(), "type changed");
            if let (Dbr::Time { timestamp: a, .. }, Dbr::Time { timestamp: b, .. }) =
                (&back, &original)
            {
                assert_eq!(a, b, "timestamp changed");
            }
            match (back.status(), original.status()) {
                (Some(a), Some(b)) => {
                    assert_eq!((a.status, a.severity), (b.status, b.severity));
                }
                (None, None) => (),
                (a, b) => panic!("alarm presence changed: {a:?} vs {b:?}"),
            }
        }
    }

    /// Which metadata each category carries, and which it does not.
    #[test]
    fn categories_project_onto_the_expected_meta_fields() {
        let basic = Dbr::Basic(DbrValue::Long(vec![1])).to_snapshot().meta;
        assert!(basic.is_empty(), "Basic carries no metadata at all");

        let status = Dbr::Status {
            status: Status {
                status: 5,
                severity: 1,
            },
            value: DbrValue::Long(vec![1]),
        }
        .to_snapshot()
        .meta;
        assert_eq!(
            status.alarm,
            Some(Alarm {
                severity: AlarmSeverity::Minor,
                status: 5,
                // CA has no message field
                message: String::new(),
            })
        );
        assert!(status.timestamp.is_none());

        let Snapshot {
            value, meta: time, ..
        } = Dbr::Time {
            status: Status::default(),
            timestamp: UNIX_EPOCH + Duration::from_secs(631_152_000),
            value: DbrValue::Long(vec![1]),
        }
        .to_snapshot();
        assert_eq!(value, Value::from(vec![1i32]));
        assert_eq!(time.alarm, Some(Alarm::none()));
        // Stored epoch-neutrally, so it reads out differently per protocol
        let stamp = time.timestamp.unwrap();
        assert_eq!(stamp.to_ca(), (0, 0));
        assert_eq!(stamp.to_posix(), (EPICS_EPOCH_OFFSET, 0));
        assert!(time.display.is_none() && time.control.is_none());
    }

    /// Units, precision and limits survive, in the range of each numeric type
    #[test]
    fn graphics_and_control_round_trip() {
        let meta = Meta::new()
            .with_alarm(Alarm {
                severity: AlarmSeverity::Major,
                status: 3,
                message: String::new(),
            })
            .with_display(Display {
                limit_low: -10.0,
                limit_high: 100.0,
                units: "mm".to_string(),
                ..Display::default()
            })
            .with_control(Control {
                limit_low: -5.0,
                limit_high: 50.0,
                min_step: 0.0,
            });
        let numbers = [
            DbrValue::Char(vec![1]),
            DbrValue::Int(vec![1]),
            DbrValue::Long(vec![1]),
            DbrValue::Float(vec![1.5]),
            DbrValue::Double(vec![1.5]),
        ];
        for number in numbers {
            let mut meta = meta.clone();
            // Only these have a precision in CA
            if matches!(number, DbrValue::Float(_) | DbrValue::Double(_)) {
                meta.display.as_mut().unwrap().precision = 3;
            }
            // The limits of this are unsigned in CA
            if matches!(number, DbrValue::Char(_)) {
                let display = meta.display.as_mut().unwrap();
                (display.limit_low, display.limit_high) = (10.0, 250.0);
                let control = meta.control.as_mut().unwrap();
                (control.limit_low, control.limit_high) = (20.0, 200.0);
            }
            let value = Value::from(&number);
            let snapshot = Snapshot::new(value.clone(), meta.clone());
            for category in [DbrCategory::Graphics, DbrCategory::Control] {
                let dbr = Dbr::from_snapshot(category, &snapshot).unwrap();
                // Including through the bytes that are sent
                let (count, bytes) = dbr.to_bytes(None);
                let dbr = Dbr::from_bytes(dbr.data_type(), count, &bytes).unwrap();
                let expected = Meta {
                    control: meta
                        .control
                        .clone()
                        .filter(|_| category == DbrCategory::Control),
                    ..meta.clone()
                };
                assert_eq!(dbr.to_snapshot(), Snapshot::new(value.clone(), expected));
            }
        }
    }

    /// Without any metadata, these are the same as converting from another category
    #[test]
    fn graphics_and_control_have_the_same_defaults_as_converting() {
        let values = [
            DbrValue::Enum(1),
            DbrValue::String(vec!["text".to_string()]),
            DbrValue::Char(vec![1]),
            DbrValue::Int(vec![1]),
            DbrValue::Long(vec![1]),
            DbrValue::Float(vec![1.0]),
            DbrValue::Double(vec![1.0]),
        ];
        for value in values {
            for category in [DbrCategory::Graphics, DbrCategory::Control] {
                let kind = DbrType {
                    basic_type: value.get_type(),
                    category,
                };
                let projected =
                    Dbr::from_snapshot(category, &Snapshot::new(&value, Meta::new())).unwrap();
                let converted = Dbr::Basic(value.clone()).convert_to(kind).unwrap();
                assert_eq!(projected, converted);
            }
        }
    }

    /// Limits that are too big for the type must not wrap around
    #[test]
    fn limits_outside_the_type_are_clamped() {
        let meta = Meta::new().with_control(Control {
            limit_low: -1e9,
            limit_high: 1e9,
            min_step: 0.0,
        });
        let dbr = Dbr::from_snapshot(DbrCategory::Control, &Snapshot::new(1i8, meta)).unwrap();
        let control = dbr.to_snapshot().meta.control.unwrap();
        assert_eq!((control.limit_low, control.limit_high), (0.0, 255.0));
    }

    #[test]
    fn ca_basic_type_rejects_what_cannot_convert() {
        assert_eq!(
            Value::from(Structure::new()).ca_basic_type().unwrap_err(),
            DbrConversionError::Unrepresentable("structure")
        );
        assert_eq!(
            Value::StructureArray(Vec::new())
                .ca_basic_type()
                .unwrap_err(),
            DbrConversionError::Unrepresentable("structure array")
        );
        assert_eq!(
            Value::VariantUnion(None).ca_basic_type().unwrap_err(),
            DbrConversionError::Unrepresentable("variant union")
        );
    }

    /// Metadata the category needs but which is absent gets the same defaults
    /// `Dbr::convert_to` uses.
    #[test]
    fn missing_metadata_falls_back_to_defaults() {
        let before = std::time::SystemTime::now();
        let dbr = Dbr::from_snapshot(DbrCategory::Time, &Snapshot::new(1i32, Meta::new())).unwrap();
        let Dbr::Time {
            status, timestamp, ..
        } = &dbr
        else {
            panic!("not a Time DBR");
        };
        assert_eq!((status.status, status.severity), (0, 0));
        assert!(*timestamp >= before);

        // A value the neutral model can hold but CA cannot still fails, per variant
        assert_eq!(
            Dbr::from_snapshot(
                DbrCategory::Time,
                &Snapshot::new(Structure::new(), Meta::new())
            )
            .unwrap_err(),
            DbrConversionError::Unrepresentable("structure")
        );
    }

    /// Alarms convert both ways, and out-of-range values are handled rather than
    /// panicking.
    #[test]
    fn alarms_convert_both_ways() {
        for severity in 0..=4i16 {
            let alarm = Alarm::from(Status {
                status: -7,
                severity,
            });
            assert_eq!(i32::from(alarm.severity), i32::from(severity));
            let back = Status::from(&alarm);
            assert_eq!((back.status, back.severity), (-7, severity));
        }

        // A severity CA should never send clamps rather than panicking
        assert_eq!(
            Alarm::from(Status {
                status: 0,
                severity: 99,
            })
            .severity,
            AlarmSeverity::Undefined
        );

        // A status only pvAccess could produce saturates into CA's i16
        assert_eq!(
            Status::from(&Alarm {
                severity: AlarmSeverity::None,
                status: i32::MAX,
                message: "dropped".to_string(),
            })
            .status,
            i16::MAX
        );
    }

    /// The projection does not disturb the existing wire path: bytes out are identical
    /// whether the DBR was built directly or via a `Snapshot`.
    #[test]
    fn projected_dbrs_encode_identically() {
        let timestamp = UNIX_EPOCH + Duration::from_secs(1_741_731_609);
        let direct = Dbr::Time {
            status: Status::default(),
            timestamp,
            value: DbrValue::Long(vec![42]),
        };
        let snapshot = direct.to_snapshot();
        let projected = Dbr::from_snapshot(DbrCategory::Time, &snapshot).unwrap();

        let wire_type = DbrType {
            basic_type: crate::dbr::DbrBasicType::Long,
            category: DbrCategory::Time,
        };
        assert_eq!(
            projected.convert_to(wire_type).unwrap().to_bytes(None),
            direct.convert_to(wire_type).unwrap().to_bytes(None)
        );
    }
}
