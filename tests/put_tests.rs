//! What the client sends when it writes, which depends on the type of the PV
#![cfg(feature = "ca")]

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use epicars::{
    Client, Provider,
    client::{PutError, PutValue},
    dbr::{Dbr, DbrType, DbrValue},
    providers::{Access, ErrorCondition, IntercomProvider, MonitorMask, SubscriberId},
    utils::connected_client_server,
    value::Snapshot,
};
use tokio::sync::{broadcast, mpsc};

/// Keeps what arrived, as our server accepts some types that an IOC does not
#[derive(Clone, Default)]
struct Recorder {
    inner: IntercomProvider,
    written: Arc<Mutex<Option<DbrValue>>>,
}

impl Provider for Recorder {
    fn provides(&self, pv_name: &str) -> bool {
        self.inner.provides(pv_name)
    }
    fn read_value(&self, pv_name: &str, kind: Option<DbrType>) -> Result<Dbr, ErrorCondition> {
        self.inner.read_value(pv_name, kind)
    }
    fn get_access_right(&self, pv_name: &str, user: Option<&str>, host: Option<&str>) -> Access {
        self.inner.get_access_right(pv_name, user, host)
    }
    fn write_value(&mut self, pv_name: &str, value: Dbr) -> Result<(), ErrorCondition> {
        *self.written.lock().unwrap() = Some(value.value().clone());
        self.inner.write_value(pv_name, value)
    }
    fn monitor_value(
        &mut self,
        pv_name: &str,
        data_type: DbrType,
        data_count: usize,
        mask: MonitorMask,
        trigger: mpsc::Sender<String>,
    ) -> Result<(SubscriberId, broadcast::Receiver<Snapshot>), ErrorCondition> {
        self.inner
            .monitor_value(pv_name, data_type, data_count, mask, trigger)
    }
    fn cancel_monitor_value(
        &mut self,
        pv_name: &str,
        subscriber: SubscriberId,
        data_type: DbrType,
        data_count: usize,
    ) {
        self.inner
            .cancel_monitor_value(pv_name, subscriber, data_type, data_count)
    }
}

async fn put(client: &Client, name: &str, value: impl Into<PutValue>) -> Result<(), PutError> {
    tokio::time::timeout(Duration::from_secs(2), client.put(name, value))
        .await
        .expect("put timed out")
}

fn text(value: &str) -> Option<DbrValue> {
    Some(DbrValue::String(vec![value.to_string()]))
}

fn bytes(value: &str) -> Option<DbrValue> {
    Some(DbrValue::Char(value.bytes().map(|b| b as i8).collect()))
}

#[tokio::test]
async fn text_is_sent_as_a_string_to_a_string_pv() {
    let mut recorder = Recorder::default();
    let pv = recorder
        .inner
        .add_pv("S", vec!["start".to_string()])
        .unwrap();
    let written = recorder.written.clone();
    let (client, _server) = connected_client_server(recorder).await;

    for value in ["written", "w", ""] {
        put(&client, "S", value).await.unwrap();
        assert_eq!(written.lock().unwrap().take(), text(value));
        assert_eq!(pv.load(), vec![value.to_string()]);
    }
    put(&client, "S", "owned".to_string()).await.unwrap();
    assert_eq!(written.lock().unwrap().take(), text("owned"));
}

#[tokio::test]
async fn text_written_to_a_number_is_the_number() {
    let mut recorder = Recorder::default();
    let pv = recorder.inner.add_pv("N", 0i32).unwrap();
    let (client, _server) = connected_client_server(recorder).await;

    put(&client, "N", "5").await.unwrap();
    assert_eq!(pv.load(), 5);
}

/// Long strings are `Char` arrays, so those still get the bytes
#[tokio::test]
async fn text_is_sent_as_bytes_to_a_char_pv() {
    let mut recorder = Recorder::default();
    let pv = recorder.inner.add_pv("LONG", "".to_string()).unwrap();
    let written = recorder.written.clone();
    let (client, _server) = connected_client_server(recorder).await;

    let long = "x".repeat(100);
    put(&client, "LONG", long.as_str()).await.unwrap();
    assert_eq!(written.lock().unwrap().take(), bytes(&long));
    assert_eq!(pv.load(), long);
}

/// A `Char` that did not come from text is a number
#[tokio::test]
async fn numbers_are_not_sent_as_text() {
    let mut recorder = Recorder::default();
    let pv = recorder
        .inner
        .add_pv("S", vec!["start".to_string()])
        .unwrap();
    let written = recorder.written.clone();
    let (client, _server) = connected_client_server(recorder).await;

    // Our server cannot store this in a string, but an IOC does, as "119"
    let _ = put(&client, "S", 119i8).await;
    assert_eq!(
        written.lock().unwrap().take(),
        Some(DbrValue::Char(vec![119]))
    );
    drop(pv);
}

#[tokio::test]
async fn a_string_that_does_not_fit_is_an_error() {
    let mut recorder = Recorder::default();
    let pv = recorder
        .inner
        .add_pv("S", vec!["start".to_string()])
        .unwrap();
    let (client, _server) = connected_client_server(recorder).await;

    let fits = "x".repeat(39);
    put(&client, "S", fits.as_str()).await.unwrap();
    for result in [
        put(&client, "S", "y".repeat(40)).await,
        put(&client, "S", vec!["y".repeat(40)]).await,
    ] {
        assert!(matches!(result, Err(PutError::StringTooLong)), "{result:?}");
    }
    assert_eq!(pv.load(), vec![fits]);
}

/// This is what `caput` sends without `-S`, whatever the type of the PV
#[tokio::test]
async fn a_string_can_be_written_to_a_text_pv() {
    let mut recorder = Recorder::default();
    let pv = recorder.inner.add_pv("TEXT", "start".to_string()).unwrap();
    let padded = recorder
        .inner
        .build_pv("PADDED", "start".to_string())
        .minimum_length(100)
        .build()
        .unwrap();
    let written = recorder.written.clone();
    let (client, _server) = connected_client_server(recorder).await;

    // Text that looks like a number is still text
    for value in ["hello", "65", "é", ""] {
        for (name, pv) in [("TEXT", &pv), ("PADDED", &padded)] {
            let result = put(&client, name, vec![value.to_string()]).await;
            assert!(result.is_ok(), "{value:?} to {name}: {result:?}");
            assert_eq!(written.lock().unwrap().take(), text(value));
            assert_eq!(pv.load(), value);
            assert_eq!(client.get::<String>(name).await.unwrap(), value);
        }
    }

    // There is only room for one, so do not pick one or join them
    let two = vec!["one".to_string(), "two".to_string()];
    assert!(put(&client, "TEXT", two).await.is_err());
    assert_eq!(pv.load(), "");
}

/// An array of `i8` is also `Char`, but is not text
#[tokio::test]
async fn a_string_written_to_an_i8_array_is_a_number() {
    let mut recorder = Recorder::default();
    let pv = recorder.inner.add_pv("BYTES", vec![1i8]).unwrap();
    let (client, _server) = connected_client_server(recorder).await;

    put(&client, "BYTES", vec!["65".to_string()]).await.unwrap();
    assert_eq!(pv.load(), vec![65]);
    let result = put(&client, "BYTES", vec!["hello".to_string()]).await;
    assert!(result.is_err());
    assert_eq!(pv.load(), vec![65]);
}

/// Otherwise the client has made the application panic, the next time that it loads the value
#[tokio::test]
async fn values_that_the_application_cannot_load_are_refused() {
    let mut recorder = Recorder::default();
    let text = recorder.inner.add_pv("TEXT", "start".to_string()).unwrap();
    let number = recorder.inner.add_pv("N", 1i32).unwrap();
    let bytes = recorder.inner.add_pv("BYTES", vec![1i8]).unwrap();
    let (client, _server) = connected_client_server(recorder).await;

    // "°C" in Latin-1, which is not valid UTF-8
    let latin1 = vec![0xB0u8 as i8, b'C' as i8];
    let result = put(&client, "TEXT", latin1.clone()).await;
    assert_eq!(text.load(), "start");
    assert!(result.is_err());
    // There is no number in an empty array
    let result = put(&client, "N", Vec::<i32>::new()).await;
    assert_eq!(number.load(), 1);
    assert!(result.is_err());

    // Both are fine where the application can load them
    put(&client, "BYTES", latin1.clone()).await.unwrap();
    assert_eq!(bytes.load(), latin1);
    put(&client, "BYTES", Vec::<i8>::new()).await.unwrap();
    assert_eq!(bytes.load(), Vec::<i8>::new());
    put(
        &client,
        "TEXT",
        "°C".bytes().map(|b| b as i8).collect::<Vec<_>>(),
    )
    .await
    .unwrap();
    assert_eq!(text.load(), "°C");
}

#[tokio::test]
async fn a_number_written_to_a_string_pv_is_text() {
    let mut provider = IntercomProvider::new();
    let pv = provider.add_pv("STRINGS", vec!["a".to_string()]).unwrap();
    let (client, _server) = connected_client_server(provider).await;
    put(&client, "STRINGS", 2.5).await.unwrap();
    assert_eq!(pv.load(), ["2.5"]);
}

/// CA's `Char` has no sign, so -1 would arrive as 255
#[tokio::test]
async fn negative_bytes_keep_their_sign() {
    let mut recorder = Recorder::default();
    let number = recorder.inner.add_pv("N", 0i32).unwrap();
    let bytes = recorder.inner.add_pv("BYTES", vec![0i8]).unwrap();
    let written = recorder.written.clone();
    let (client, _server) = connected_client_server(recorder).await;
    put(&client, "N", -1i8).await.unwrap();
    assert_eq!(number.load(), -1);
    put(&client, "BYTES", vec![-1i8]).await.unwrap();
    assert_eq!(bytes.load(), [-1]);
    assert_eq!(
        written.lock().unwrap().take(),
        Some(DbrValue::Char(vec![-1]))
    );
}

/// An application can use types that CA does not have
#[tokio::test]
async fn unsigned_and_64_bit_numbers() {
    let mut provider = IntercomProvider::new();
    let byte = provider.add_pv("U8", 200u8).unwrap();
    let short = provider.add_pv("U16", u16::MAX).unwrap();
    let long = provider.add_pv("U32", u32::MAX).unwrap();
    let huge = provider.add_pv("I64", vec![1i64 << 40]).unwrap();
    let (client, _server) = connected_client_server(provider).await;

    assert_eq!(client.get::<i32>("U8").await.unwrap(), 200);
    assert_eq!(client.get::<i32>("U16").await.unwrap(), 65535);
    assert_eq!(client.get::<f64>("U32").await.unwrap(), 4294967295.0);
    let got = client.get::<Vec<f64>>("I64").await.unwrap();
    assert_eq!(got, [1099511627776.0]);

    put(&client, "U8", 255i32).await.unwrap();
    put(&client, "U16", 40000i32).await.unwrap();
    put(&client, "U32", "3000000000").await.unwrap();
    put(&client, "I64", vec![-1.0, 2.0]).await.unwrap();
    assert!(put(&client, "U8", 256i32).await.is_err());
    assert!(put(&client, "U32", -1i32).await.is_err());
    assert_eq!(byte.load(), 255);
    assert_eq!(short.load(), 40000);
    assert_eq!(long.load(), 3_000_000_000);
    assert_eq!(huge.load(), [-1, 2]);
}
