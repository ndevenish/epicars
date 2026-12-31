use crate::dbr::{DbrBasicType, DbrValue, MAX_STRING_SIZE};

/// A value that can be written to a PV with [`Client::put`](crate::Client::put)
///
/// This is made from anything that the client can write, and remembers whether that was text,
/// because what to send then depends on the type of the PV:
///
/// - To a PV of `Char`, text is sent as its bytes, which is how long strings are written.
/// - To anything else it is sent as a string, which the server converts. For example, `"5"`
///   written to a number is 5, and the name of a choice written to an enum selects it.
///
/// A [`DbrValue`] is sent as whatever type it is, so one made from a `&str` is a `Char` array,
/// and not text.
///
/// This type is temporary: it is expected to be replaced by a protocol-neutral value type. Pass
/// values to [`Client::put`](crate::Client::put) directly, and avoid naming this type.
#[derive(Debug, Clone)]
pub struct PutValue {
    value: DbrValue,
    text: Option<String>,
}

impl PutValue {
    /// What to send to a PV of this type, unless it has a string that is too long to send
    pub(super) fn for_type(self, native_type: DbrBasicType) -> Option<DbrValue> {
        let value = match self.text {
            Some(text) if native_type != DbrBasicType::Char => DbrValue::String(vec![text]),
            _ => self.value,
        };
        // Strings are sent with a terminating null, and must not be cut short
        match &value {
            DbrValue::String(items) if items.iter().any(|s| s.len() >= MAX_STRING_SIZE) => None,
            _ => Some(value),
        }
    }
}

impl From<String> for PutValue {
    fn from(text: String) -> Self {
        PutValue {
            value: text.as_str().into(),
            text: Some(text),
        }
    }
}

impl From<&str> for PutValue {
    fn from(text: &str) -> Self {
        text.to_string().into()
    }
}

macro_rules! impl_put_value_from {
    ($($typ:ty),*) => {
        $(impl From<$typ> for PutValue {
            fn from(value: $typ) -> Self {
                PutValue {
                    value: value.into(),
                    text: None,
                }
            }
        })*
    };
}
impl_put_value_from!(DbrValue, bool, i8, i16, i32, f32, f64);
impl_put_value_from!(&i8, &i16, &i32, &f32, &f64);
impl_put_value_from!(Vec<String>, Vec<i8>, Vec<i16>, Vec<i32>, Vec<f32>, Vec<f64>);
impl_put_value_from!(
    &Vec<String>,
    &Vec<i8>,
    &Vec<i16>,
    &Vec<i32>,
    &Vec<f32>,
    &Vec<f64>
);
