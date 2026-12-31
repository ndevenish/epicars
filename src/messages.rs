#![allow(dead_code)]

//! Implementations of CA message types and utilities to constrct/\[de\]serialize them
//!
//! The central enum is [`Message`], which represents any message that can be sent
//! through CA and it's utility function [`Message::read_server_message`], which
//! directly parses a message from a TCP stream.
//!
//! Not implemented yet:
//! - Deprecated `CA_PROTO_READ` and `CA_PROTO_READ_SYNC`.
//! - Obsolete `CA_PROTO_BUILD`, `CA_PROTO_READ_BUILD`, `CA_PROTO_SIGNAL`, and
//!   `CA_PROTO_SNAPSHOT`.
//! - `CA_PROTO_NOT_FOUND` over unclear rules as to when it is sent.
//!
use std::{
    fmt::Display,
    io::{self, Cursor},
    net::Ipv4Addr,
    num::NonZeroUsize,
    ops::{Shl, Shr},
};

use nom::{
    Err, IResult, Parser,
    bytes::complete::take,
    combinator::all_consuming,
    error::{ErrorKind, ParseError},
    multi::many0,
    number::complete::{be_f32, be_u16, be_u32},
};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio_util::{
    bytes::{Buf, BytesMut},
    codec::{Decoder, Encoder},
};
use tracing::{trace, warn};

use crate::dbr::{Dbr, DbrBasicType, DbrType};
use bitflags::bitflags;

const EPICS_VERSION: u16 = 13;

/// A basic trait to tie message parsing/serialization to a struct.
///
/// Also adds common interface for writing a message struct to a writer.
pub trait CAMessage: TryFrom<RawMessage> {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()>;
    fn parse(input: &[u8]) -> IResult<&[u8], Self> {
        let (i, raw) = RawMessage::parse(input)?;
        let converted: Self = raw
            .try_into()
            .map_err(|_| nom::Err::Error(nom::error::Error::new(input, ErrorKind::IsNot)))?;

        Ok((i, converted))
    }
}

/// Represents the content of any message
///
/// This is via header parsing (accounting for large headers) and then
/// automatically reading the payload. When writing, it will
/// automatically pad the output payload to the correct multiple of 8
/// bytes (although this will not avoid the necessity of adding a zero
/// byte to the end of String).
///
/// Other messages can be parsed from a RawMessage with [`TryFrom<RawMessage>`].
#[derive(Default, Debug)]
pub struct RawMessage {
    pub command: u16,
    field_1_data_type: u16,
    field_2_data_count: u32,
    field_3_parameter_1: u32,
    field_4_parameter_2: u32,
    payload: Vec<u8>,
}

pub struct RawMessageDecoder;

impl Decoder for RawMessageDecoder {
    type Item = RawMessage;
    type Error = std::io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        // Not enough data for a whole header is the only way that parsing one can fail
        let Ok((rest, header)) = MessageHeader::parse(src) else {
            return Ok(None);
        };
        let header_len = src.len() - rest.len();
        // Now we have the full header, we know how long the payload is
        let full_message_length = header_len + (header.payload_size as usize);
        src.reserve(full_message_length);
        if src.len() < full_message_length {
            return Ok(None);
        }
        let payload = src[header_len..full_message_length].to_owned();
        debug_assert!(payload.len() == header.payload_size as usize);
        src.advance(full_message_length);
        // Now we have all of the data!
        Ok(Some(RawMessage {
            command: header.command,
            field_1_data_type: header.field_1_data_type,
            field_2_data_count: header.field_2_data_count,
            field_3_parameter_1: header.field_3_parameter_1,
            field_4_parameter_2: header.field_4_parameter_2,
            payload,
        }))
    }
}

impl RawMessage {
    async fn read<T: AsyncRead + Unpin>(source: &mut T) -> Result<RawMessage, MessageError> {
        let mut data = vec![0u8; HEADER_SIZE];
        source.read_exact(&mut data).await?;
        if data[2..4] == EXTENDED_MARKER.to_be_bytes() {
            data.resize(EXTENDED_HEADER_SIZE, 0);
            source.read_exact(&mut data[HEADER_SIZE..]).await?;
        }
        let (_, header) = MessageHeader::parse(&data)?;
        let mut payload = vec![0u8; header.payload_size as usize];
        source.read_exact(&mut payload).await?;
        Ok(RawMessage {
            command: header.command,
            field_1_data_type: header.field_1_data_type,
            field_2_data_count: header.field_2_data_count,
            field_3_parameter_1: header.field_3_parameter_1,
            field_4_parameter_2: header.field_4_parameter_2,
            payload,
        })
    }
    fn payload_as_string(&self) -> String {
        let input = self.payload.as_slice();
        padded_string(input.len())(input).unwrap().1
    }
    fn payload_size(&self) -> usize {
        self.payload.len()
    }
    fn expect_id(&self, id: u16) -> Result<(), MessageError> {
        if self.command == id {
            Ok(())
        } else {
            Err(MessageError::IncorrectCommandId(self.command, id))
        }
    }
    pub fn parse(input: &[u8]) -> IResult<&[u8], Self>
    where
        Self: Sized,
    {
        let (input, header) = MessageHeader::parse(input)?;
        let (input, payload) = take(header.payload_size)(input)?;
        Ok((
            input,
            RawMessage {
                command: header.command,
                payload: payload.to_vec(),
                field_1_data_type: header.field_1_data_type,
                field_2_data_count: header.field_2_data_count,
                field_3_parameter_1: header.field_3_parameter_1,
                field_4_parameter_2: header.field_4_parameter_2,
            },
        ))
    }
    pub fn parse_all(buffer: &[u8]) -> Result<Vec<RawMessage>, MessageError> {
        let (_, messages) = all_consuming(many0(RawMessage::parse)).parse(buffer)?;
        Ok(messages)
    }
}

impl CAMessage for RawMessage {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        let payload_size = self.payload.len().div_ceil(8) * 8;
        let header: MessageHeader = self.into();
        header.write(writer)?;

        writer.write_all(&self.payload)?;
        let extra_bytes = payload_size - self.payload.len();
        if extra_bytes > 0 {
            writer.write_all(&vec![0; extra_bytes])?;
        }

        Ok(())
    }
}

const HEADER_SIZE: usize = 16;
/// Size of the header used when the payload size or data count do not fit in 16 bits
const EXTENDED_HEADER_SIZE: usize = 24;
/// Sent in place of the payload size, to say that this is an extended header
const EXTENDED_MARKER: u16 = 0xFFFF;

/// Represent/parse just the header of a message, without trying to read the payload.
#[derive(Debug)]
pub struct MessageHeader {
    pub command: u16,
    pub payload_size: u32,
    pub field_1_data_type: u16,
    pub field_2_data_count: u32,
    pub field_3_parameter_1: u32,
    pub field_4_parameter_2: u32,
}

impl MessageHeader {
    pub fn header_size(&self) -> usize {
        if self.payload_size < 0xFFFF && self.field_2_data_count <= 0xFFFF {
            HEADER_SIZE
        } else {
            EXTENDED_HEADER_SIZE
        }
    }

    pub fn parse(input: &[u8]) -> IResult<&[u8], Self>
    where
        Self: Sized,
    {
        let (input, command) = be_u16(input)?;
        let (input, payload_size) = be_u16(input)?;
        // "Data Type" is always here, even in large packet headers
        let (input, field_1) = be_u16(input)?;

        // Handle packets that could be large
        if payload_size == EXTENDED_MARKER {
            let (input, _) = take(2usize)(input)?;
            let (input, field_3) = be_u32(input)?;
            let (input, field_4) = be_u32(input)?;
            let (input, payload_size) = be_u32(input)?;
            let (input, field_2) = be_u32(input)?;

            Ok((
                input,
                Self {
                    command,
                    payload_size,
                    field_1_data_type: field_1,
                    field_2_data_count: field_2,
                    field_3_parameter_1: field_3,
                    field_4_parameter_2: field_4,
                },
            ))
        } else {
            let (input, field_2) = be_u16(input)?;
            let (input, field_3) = be_u32(input)?;
            let (input, field_4) = be_u32(input)?;
            Ok((
                input,
                Self {
                    command,
                    field_1_data_type: field_1,
                    field_2_data_count: field_2 as u32,
                    field_3_parameter_1: field_3,
                    field_4_parameter_2: field_4,
                    payload_size: payload_size as u32,
                },
            ))
        }
    }
}

impl From<&RawMessage> for MessageHeader {
    fn from(value: &RawMessage) -> Self {
        Self {
            command: value.command,
            field_1_data_type: value.field_1_data_type,
            field_2_data_count: value.field_2_data_count,
            field_3_parameter_1: value.field_3_parameter_1,
            field_4_parameter_2: value.field_4_parameter_2,
            payload_size: value.payload_size() as u32,
        }
    }
}
impl From<RawMessage> for MessageHeader {
    fn from(value: RawMessage) -> Self {
        MessageHeader::from(&value)
    }
}

impl CAMessage for MessageHeader {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        let payload_size = self.payload_size.div_ceil(8) * 8;

        writer.write_all(&self.command.to_be_bytes())?;
        if payload_size < 0xFFFF && self.field_2_data_count <= 0xFFFF {
            writer.write_all(&(payload_size as u16).to_be_bytes())?;
            writer.write_all(&self.field_1_data_type.to_be_bytes())?;
            writer.write_all(&(self.field_2_data_count as u16).to_be_bytes())?;
            writer.write_all(&self.field_3_parameter_1.to_be_bytes())?;
            writer.write_all(&self.field_4_parameter_2.to_be_bytes())?;
        } else {
            writer.write_all(&EXTENDED_MARKER.to_be_bytes())?;
            writer.write_all(&self.field_1_data_type.to_be_bytes())?;
            writer.write_all(&0u16.to_be_bytes())?;
            writer.write_all(&self.field_3_parameter_1.to_be_bytes())?;
            writer.write_all(&self.field_4_parameter_2.to_be_bytes())?;
            writer.write_all(&payload_size.to_be_bytes())?;
            writer.write_all(&self.field_2_data_count.to_be_bytes())?;
        }
        Ok(())
    }
}

/// Represent any message.
///
/// Provides utility function [`Message::read_server_message`] to translate a
/// raw stream into parsed messages.
#[derive(Default, Debug)]
pub enum Message {
    AccessRights(AccessRights),
    ClearChannel(ClearChannel),
    ClientName(ClientName),
    CreateChannel(CreateChannel),
    CreateChannelFailure(CreateChannelFailure),
    CreateChannelResponse(CreateChannelResponse),
    ECAError(ECAError),
    #[default]
    Echo,
    EventAdd(EventAdd),
    EventAddResponse(EventAddResponse),
    EventCancel(EventCancel),
    EventCancelResponse(EventCancelResponse),
    EventsOff,
    EventsOn,
    HostName(HostName),
    ReadNotify(ReadNotify),
    ReadNotifyResponse(ReadNotifyResponse),
    RsrvIsUp(RsrvIsUp),
    Search(Search),
    SearchResponse(SearchResponse),
    ServerDisconnect(ServerDisconnect),
    Write(Write),
    WriteNotify(WriteNotify),
    WriteNotifyResponse(WriteNotifyResponse),
    Version(Version),
}

impl AsBytes for Message {
    fn as_bytes(&self) -> Vec<u8> {
        match self {
            Message::AccessRights(msg) => msg.as_bytes(),
            Message::ClearChannel(msg) => msg.as_bytes(),
            Message::ClientName(msg) => msg.as_bytes(),
            Message::CreateChannel(msg) => msg.as_bytes(),
            Message::CreateChannelFailure(msg) => msg.as_bytes(),
            Message::CreateChannelResponse(msg) => msg.as_bytes(),
            Message::ECAError(msg) => msg.as_bytes(),
            Message::Echo => Echo.as_bytes(),
            Message::EventAdd(message) => message.as_bytes(),
            Message::EventCancel(message) => message.as_bytes(),
            Message::EventCancelResponse(message) => message.as_bytes(),
            Message::EventAddResponse(message) => message.as_bytes(),
            Message::EventsOff => EventsOff.as_bytes(),
            Message::EventsOn => EventsOn.as_bytes(),
            Message::HostName(msg) => msg.as_bytes(),
            Message::ReadNotify(msg) => msg.as_bytes(),
            Message::ReadNotifyResponse(msg) => msg.as_bytes(),
            Message::RsrvIsUp(msg) => msg.as_bytes(),
            Message::Search(msg) => msg.as_bytes(),
            Message::SearchResponse(msg) => msg.as_bytes(),
            Message::ServerDisconnect(msg) => msg.as_bytes(),
            Message::Version(msg) => msg.as_bytes(),
            Message::Write(msg) => msg.as_bytes(),
            Message::WriteNotify(msg) => msg.as_bytes(),
            Message::WriteNotifyResponse(msg) => msg.as_bytes(),
        }
    }
}

impl Message {
    /// Parse message sent to the client, directly from a stream.
    ///
    /// Handles any message that could be sent to the client, not messages that could be
    /// sent to a server. This is because some response messages have the same command
    /// ID but different fields, so it is impossible to tell which is which purely from
    /// the contents of the message.
    pub async fn read_client_message<T: AsyncRead + Unpin>(
        source: &mut T,
    ) -> Result<Self, MessageError> {
        let message = RawMessage::read(source).await?;
        Self::from_raw_client_message(message)
    }

    pub fn from_raw_client_message(message: RawMessage) -> Result<Self, MessageError> {
        Ok(match message.command {
            0 => Self::Version(message.try_into()?),
            // Command parameter 1 is overloaded for both EventAddResponse and EventCancelResponse
            // - make a best guess at trying to work out which one it was... IF this
            // isn't enough then we will need to start storing EventAdd so we can
            // exactly match up.
            1 => match (message.payload_size(), message.field_2_data_count) {
                (0, 0) => Self::EventCancelResponse(message.try_into()?),
                _ => Self::EventAddResponse(message.try_into()?),
            },
            6 => Self::SearchResponse(message.try_into()?),
            11 => Self::ECAError(message.try_into()?),
            15 => Self::ReadNotifyResponse(message.try_into()?),
            18 => Self::CreateChannelResponse(message.try_into()?),
            19 => Self::WriteNotifyResponse(message.try_into()?),
            22 => Self::AccessRights(message.try_into()?),
            23 => Self::Echo,
            26 => Self::CreateChannelFailure(message.try_into()?),
            27 => Self::ServerDisconnect(message.try_into()?),
            unknown => Err(MessageError::UnknownCommandId(unknown))?,
        })
    }

    pub fn parse_many_client_messages(buffer: &[u8]) -> Result<Vec<Message>, MessageError> {
        let messages = RawMessage::parse_all(buffer)?;
        let result: Result<Vec<Message>, MessageError> = messages
            .into_iter()
            .map(Message::from_raw_client_message)
            .collect();
        result
    }

    /// Parse message sent to the server, directly from a stream.
    ///
    /// Handles any message that could be sent to the server, not messages that could be
    /// sent to a client. This is because some response messages have the same command
    /// ID but different fields, so it is impossible to tell which is which purely from
    /// the contents of the message.
    pub async fn read_server_message<T: AsyncRead + Unpin>(
        source: &mut T,
    ) -> Result<Self, MessageError> {
        let message = RawMessage::read(source).await?;
        Self::from_raw_server_message(message)
    }
    pub fn from_raw_server_message(message: RawMessage) -> Result<Self, MessageError> {
        Ok(match message.command {
            0 => Self::Version(message.try_into()?),
            1 => Self::EventAdd(message.try_into()?),
            2 => Self::EventCancel(message.try_into()?),
            4 => Self::Write(message.try_into()?),
            6 => Self::Search(message.try_into()?),
            8 => Self::EventsOff,
            9 => Self::EventsOn,
            12 => Self::ClearChannel(message.try_into()?),
            15 => Self::ReadNotify(message.try_into()?),
            18 => Self::CreateChannel(message.try_into()?),
            19 => Self::WriteNotify(message.try_into()?),
            23 => Self::Echo,
            20 => Self::ClientName(message.try_into()?),
            21 => Self::HostName(message.try_into()?),
            unknown => Err(MessageError::UnknownCommandId(unknown))?,
        })
    }
    pub fn parse_many_server_messages(buffer: &[u8]) -> Result<Vec<Message>, MessageError> {
        let messages = RawMessage::parse_all(buffer)?;
        let result: Result<Vec<Message>, MessageError> = messages
            .into_iter()
            .map(Message::from_raw_server_message)
            .collect();
        result
    }

    pub async fn write_all_messages<T: AsyncWriteExt + Unpin>(
        messages: &[Message],
        to: &mut T,
    ) -> io::Result<()> {
        let buffer: Vec<u8> = messages
            .iter()
            .flat_map(|m| {
                trace!("Writing: {m:?}");
                m.as_bytes()
            })
            .collect();
        to.write_all(&buffer).await
    }
}

/// Macro to help define all the From<X> implementations
macro_rules! impl_from_for {
    ($parent:ident: $($ty:ident),* $(,)?) => {
        $(
            impl From<$ty> for $parent {
                fn from(value: $ty) -> Self {
                    $parent::$ty(value)
                }
            }
        )*
    };
}

impl_from_for!(
    Message:
    AccessRights,
    ClearChannel,
    ClientName,
    CreateChannel,
    CreateChannelFailure,
    CreateChannelResponse,
    ECAError,
    EventAdd,
    EventCancel,
    EventAddResponse,
    EventCancelResponse,
    HostName,
    ReadNotify,
    ReadNotifyResponse,
    RsrvIsUp,
    Search,
    SearchResponse,
    ServerDisconnect,
    Write,
    WriteNotify,
    WriteNotifyResponse,
    Version
);

/// Handle only messages that can be sent to the client
#[derive(Default, Debug)]
pub enum ClientMessage {
    AccessRights(AccessRights),
    CreateChannelFailure(CreateChannelFailure),
    CreateChannelResponse(CreateChannelResponse),
    ECAError(ECAError),
    #[default]
    Echo,
    EventAddResponse(EventAddResponse),
    EventCancelResponse(EventCancelResponse),
    ReadNotifyResponse(ReadNotifyResponse),
    SearchResponse(SearchResponse),
    ServerDisconnect(ServerDisconnect),
    Version(Version),
    WriteNotifyResponse(WriteNotifyResponse),
}

impl_from_for!(
    ClientMessage:
    EventAddResponse,
    SearchResponse,
    ECAError,
    ReadNotifyResponse,
    CreateChannelResponse,
    WriteNotifyResponse,
    AccessRights,
    CreateChannelFailure,
    ServerDisconnect
);

impl ClientMessage {
    /// Parse message sent to the client, directly from a stream.
    ///
    /// Handles any message that could be sent to the client, not messages that could be
    /// sent to a server. This is because some response messages have the same command
    /// ID but different fields, so it is impossible to tell which is which purely from
    /// the contents of the message.
    pub async fn read_message<T: AsyncRead + Unpin>(source: &mut T) -> Result<Self, MessageError> {
        let message = RawMessage::read(source).await?;
        message.try_into()
    }

    pub fn parse_many(buffer: &[u8]) -> Result<Vec<Self>, MessageError> {
        let messages = RawMessage::parse_all(buffer)?;
        let result: Result<Vec<Self>, MessageError> =
            messages.into_iter().map(|m| m.try_into()).collect();
        result
    }
}

impl TryFrom<RawMessage> for ClientMessage {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        Ok(match value.command {
            0 => Self::Version(value.try_into()?),
            1 => match (value.payload_size(), value.field_2_data_count) {
                (0, 0) => Self::EventCancelResponse(value.try_into()?),
                _ => Self::EventAddResponse(value.try_into()?),
            },
            6 => Self::SearchResponse(value.try_into()?),
            11 => Self::ECAError(value.try_into()?),
            15 => Self::ReadNotifyResponse(value.try_into()?),
            18 => Self::CreateChannelResponse(value.try_into()?),
            19 => Self::WriteNotifyResponse(value.try_into()?),
            22 => Self::AccessRights(value.try_into()?),
            23 => Self::Echo,
            26 => Self::CreateChannelFailure(value.try_into()?),
            27 => Self::ServerDisconnect(value.try_into()?),
            unknown => Err(MessageError::UnknownCommandId(unknown))?,
        })
    }
}

impl Decoder for ClientMessage {
    type Item = ClientMessage;
    type Error = MessageError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        // An error here would end the stream, but we know where a bad message ends and so
        // can carry on with the next one.
        while let Some(message) = RawMessageDecoder.decode(src)? {
            let command = message.command;
            match message.try_into() {
                Ok(message) => return Ok(Some(message)),
                Err(e) => warn!("Ignoring message with command {command} from server: {e}"),
            }
        }
        Ok(None)
    }
}

impl Encoder<Message> for Message {
    type Error = io::Error;

    fn encode(&mut self, item: Message, dst: &mut BytesMut) -> Result<(), Self::Error> {
        dst.extend_from_slice(&item.as_bytes());
        Ok(())
    }
}
// /// Represent any message that can be sent to a Server
// pub enum ServerMessage {
//     ClearChannel(ClearChannel),
//     ClientName(ClientName),
//     CreateChannel(CreateChannel),
//     Echo,
//     EventAdd(EventAdd),
//     EventCancel(EventCancel),
//     EventsOff,
//     EventsOn,
//     HostName(HostName),
//     ReadNotify(ReadNotify),
//     Search(Search),
//     Write(Write),
//     WriteNotify(WriteNotify),
//     Version(Version),
// }

// impl ServerMessage {
//     /// Parse message sent to the server, directly from a stream.
//     ///
//     /// Handles any message that could be sent to the server, not messages that could be
//     /// sent to a client. This is because some response messages have the same command
//     /// ID but different fields, so it is impossible to tell which is which purely from
//     /// the contents of the message.
//     pub async fn parse<T: AsyncRead + Unpin>(source: &mut T) -> Result<Self, MessageError> {
//         let message = RawMessage::read(source).await?;

//         Ok(match message.command {
//             0 => Self::Version(message.try_into()?),
//             1 => Self::EventAdd(message.try_into()?),
//             2 => Self::EventCancel(message.try_into()?),
//             4 => Self::Write(message.try_into()?),
//             6 => Self::Search(message.try_into()?),
//             8 => Self::EventsOff,
//             9 => Self::EventsOn,
//             12 => Self::ClearChannel(message.try_into()?),
//             15 => Self::ReadNotify(message.try_into()?),
//             19 => Self::WriteNotify(message.try_into()?),
//             18 => Self::CreateChannel(message.try_into()?),
//             20 => Self::ClientName(message.try_into()?),
//             21 => Self::HostName(message.try_into()?),
//             23 => Self::Echo,
//             unknown => Err(MessageError::UnknownCommandId(unknown))?,
//         })
//     }
// }

// impl From<ServerMessage> for Message {
//     fn from(value: ServerMessage) -> Self {
//         match value {
//             ServerMessage::ClearChannel(msg) => Message::ClearChannel(msg),
//             ServerMessage::ClientName(msg) => Message::ClientName(msg),
//             ServerMessage::CreateChannel(msg) => Message::CreateChannel(msg),
//             ServerMessage::Echo => Message::Echo,
//             ServerMessage::EventAdd(msg) => Message::EventAdd(msg),
//             ServerMessage::EventCancel(msg) => Message::EventCancel(msg),
//             ServerMessage::EventsOff => Message::EventsOff,
//             ServerMessage::EventsOn => Message::EventsOn,
//             ServerMessage::HostName(msg) => Message::HostName(msg),
//             ServerMessage::ReadNotify(msg) => Message::ReadNotify(msg),
//             ServerMessage::Search(msg) => Message::Search(msg),
//             ServerMessage::Write(msg) => Message::Write(msg),
//             ServerMessage::WriteNotify(msg) => Message::WriteNotify(msg),
//             ServerMessage::Version(msg) => Message::Version(msg),
//         }
//     }
// }

/// Unified thiserror enum to represent failures from functions in this module.
#[derive(Error, Debug)]
pub enum MessageError {
    #[error("IO Error Occured: {0}")]
    IO(#[from] io::Error),
    #[error("An error occured parsing a message")]
    ParsingError(#[from] nom::Err<nom::error::Error<Vec<u8>>>),
    #[error("Unknown command ID: {0}")]
    UnknownCommandId(u16),
    #[error("Got a valid message but is not valid at this state: {0:?}")]
    UnexpectedMessage(Message),
    #[error("Message command ID ({0}) does not match expected ({1})")]
    IncorrectCommandId(u16, u16),
    #[error("Invalid message field: {0}")]
    InvalidField(String),
    #[error("Error: {0}")]
    ErrorResponse(ErrorCondition),
    #[error("An unknown error occured: {0}")]
    Unknown(String),
}

impl From<nom::Err<nom::error::Error<&[u8]>>> for MessageError {
    fn from(err: nom::Err<nom::error::Error<&[u8]>>) -> Self {
        MessageError::ParsingError(err.to_owned())
    }
}
impl From<nom::Err<MessageError>> for MessageError {
    fn from(value: nom::Err<MessageError>) -> Self {
        match value {
            Err::Error(err) => err,
            Err::Failure(err) => err,
            _ => panic!("Not sure how to handle"),
        }
    }
}

impl ParseError<&[u8]> for MessageError {
    fn from_error_kind(input: &[u8], kind: ErrorKind) -> Self {
        MessageError::ParsingError(nom::Err::Error(nom::error::Error::from_error_kind(
            input.to_vec(),
            kind,
        )))
    }
    fn append(input: &[u8], kind: ErrorKind, _other: Self) -> Self {
        Self::from_error_kind(input, kind)
    }
    fn from_char(input: &[u8], _: char) -> Self {
        Self::from_error_kind(input, ErrorKind::Char)
    }
    fn or(self, other: Self) -> Self {
        other
    }
}

/// Parse a zero-padded string, where there could be several zeros at the end of the string.
fn padded_string(length: usize) -> impl for<'a> FnMut(&'a [u8]) -> IResult<&'a [u8], String> {
    move |input| {
        let (input, raw_string) = take(length)(input)?;
        let strlen = raw_string.iter().position(|&c| c == 0x00).unwrap_or(length);
        Ok((
            input,
            String::from_utf8_lossy(&raw_string[0..strlen]).into_owned(),
        ))
    }
}

fn pad_string(string: &str) -> Vec<u8> {
    let mut bytes = string.as_bytes().to_vec();
    let padded_len = (bytes.len() + 1).div_ceil(8) * 8;
    bytes.resize(padded_len, 0);
    bytes
}

/// Message CA_PROTO_RSRV_IS_UP.
///
/// Beacon sent by a server when it becomes available. Beacons are also
/// sent out periodically to announce the server is still alive. Another
/// function of beacons is to allow detection of changes in network
/// topology. Sent over UDP.
#[derive(Debug, Default)]
pub struct RsrvIsUp {
    pub server_port: u16,
    pub beacon_id: u32,
    pub server_ip: Option<Ipv4Addr>,
    pub protocol_version: u16,
}

/// Message REPEATER_REGISTER.
///
/// Sent by a client to the CA repeater on the same host, to ask it to pass on
/// the beacons that it receives. Sent over UDP.
#[derive(Debug)]
pub struct RepeaterRegister {
    pub client_ip: Ipv4Addr,
}

impl TryFrom<RawMessage> for RepeaterRegister {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(24)?;
        Ok(RepeaterRegister {
            client_ip: value.field_4_parameter_2.into(),
        })
    }
}

impl CAMessage for RepeaterRegister {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        writer.write_all(&24_u16.to_be_bytes())?;
        writer.write_all(&[0; 10])?;
        writer.write_all(&self.client_ip.octets())
    }
}

/// Message REPEATER_CONFIRM.
///
/// Reply from the CA repeater to a [`RepeaterRegister`]. Sent over UDP.
#[derive(Debug)]
pub struct RepeaterConfirm {
    pub repeater_ip: Ipv4Addr,
}

impl TryFrom<RawMessage> for RepeaterConfirm {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(17)?;
        Ok(RepeaterConfirm {
            repeater_ip: value.field_4_parameter_2.into(),
        })
    }
}

impl CAMessage for RepeaterConfirm {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        writer.write_all(&17_u16.to_be_bytes())?;
        writer.write_all(&[0; 10])?;
        writer.write_all(&self.repeater_ip.octets())
    }
}

/// Utility trait for objects that can be turned into raw byte streams
pub trait AsBytes {
    fn as_bytes(&self) -> Vec<u8>;
}
impl<T> AsBytes for T
where
    T: CAMessage,
{
    fn as_bytes(&self) -> Vec<u8> {
        let mut buffer = Cursor::new(Vec::new());
        self.write(&mut buffer).unwrap();
        buffer.into_inner()
    }
}

impl TryFrom<RawMessage> for RsrvIsUp {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(0x0D)?;
        Ok(RsrvIsUp {
            server_port: value.field_2_data_count as u16,
            beacon_id: value.field_3_parameter_1,
            server_ip: match value.field_4_parameter_2 {
                0u32 => None,
                _ => Some(Ipv4Addr::from(value.field_4_parameter_2)),
            },
            protocol_version: value.field_1_data_type,
        })
    }
}

impl CAMessage for RsrvIsUp {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        writer.write_all(&13_u16.to_be_bytes())?;
        writer.write_all(&0_u16.to_be_bytes())?;
        writer.write_all(&EPICS_VERSION.to_be_bytes())?;
        writer.write_all(&self.server_port.to_be_bytes())?;
        writer.write_all(&self.beacon_id.to_be_bytes())?;
        if let Some(ip) = &self.server_ip {
            writer.write_all(&ip.octets())?;
        } else {
            writer.write_all(&0u32.to_be_bytes())?;
        }
        Ok(())
    }
}

/// Message CA_PROTO_VERSION.
///
/// Exchanges client and server protocol versions and desired circuit
/// priority. MUST be the first message sent, by both client and server,
/// when a new TCP (Virtual Circuit) connection is established. It is
/// also sent as the first message in UDP search messages.
#[derive(Debug)]
pub struct Version {
    pub priority: u16,
    pub protocol_version: u16,
}
impl Version {
    pub fn is_compatible(&self) -> bool {
        self.protocol_version == EPICS_VERSION
    }
}
impl Default for Version {
    fn default() -> Self {
        Version {
            priority: 0,
            protocol_version: EPICS_VERSION,
        }
    }
}
impl TryFrom<RawMessage> for Version {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(0)?;
        Ok(Version {
            priority: value.field_1_data_type,
            protocol_version: value.field_2_data_count as u16,
        })
    }
}

impl CAMessage for Version {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 0,
            field_1_data_type: self.priority,
            field_2_data_count: EPICS_VERSION as u32,
            ..Default::default()
        }
        .write(writer)
    }
}

/// Message CA_PROTO_SEARCH.
///
/// Searches for a given channel name. Sent over UDP or TCP.
#[derive(Debug, Clone, PartialEq)]
pub struct Search {
    pub search_id: u32,
    pub channel_name: String,
    /// Indicating whether failed search response should be returned.
    pub should_reply: bool,
    pub protocol_version: u16,
}
impl Default for Search {
    fn default() -> Self {
        Self {
            search_id: 0,
            channel_name: String::new(),
            should_reply: false,
            protocol_version: EPICS_VERSION,
        }
    }
}
impl Search {
    /// Construct a search response. is_udp required because field is
    /// only present when the intended target is UDP.
    pub fn respond(
        &self,
        server_ip: Option<Ipv4Addr>,
        port_number: u16,
        is_udp: bool,
    ) -> SearchResponse {
        SearchResponse {
            port_number,
            server_ip,
            search_id: self.search_id,
            protocol_version: if is_udp { Some(EPICS_VERSION) } else { None },
        }
    }
}
impl TryFrom<RawMessage> for Search {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(6)?;
        Ok(Search {
            should_reply: value.field_1_data_type == 10,
            protocol_version: value.field_2_data_count as u16,
            search_id: value.field_3_parameter_1,
            channel_name: value.payload_as_string(),
        })
    }
}
impl CAMessage for Search {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 6,
            field_1_data_type: if self.should_reply { 10 } else { 5 },
            field_2_data_count: EPICS_VERSION as u32,
            field_3_parameter_1: self.search_id,
            field_4_parameter_2: self.search_id,
            payload: pad_string(&self.channel_name),
        }
        .write(writer)
    }
}

/// Response message sent in reply to a [`Search`].
#[derive(Debug)]
pub struct SearchResponse {
    pub port_number: u16,
    pub search_id: u32,
    /// Server to connect to, if different from the message sender
    pub server_ip: Option<Ipv4Addr>,
    /// Protocol version only present if this is being sent as UDP
    pub protocol_version: Option<u16>,
}

impl TryFrom<RawMessage> for SearchResponse {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(6)?;
        assert!(value.payload_size() == 0 || value.payload_size() == 8);
        Ok(SearchResponse {
            port_number: value.field_1_data_type,
            server_ip: match value.field_3_parameter_1 {
                0xFFFFFFFFu32 => None,
                i => Some(Ipv4Addr::from(i)),
            },
            search_id: value.field_4_parameter_2,
            protocol_version: if value.payload_size() == 0 {
                None
            } else {
                Some(
                    be_u16::<&[u8], nom::error::Error<&[u8]>>(value.payload.as_slice())
                        .unwrap()
                        .1,
                )
            },
        })
    }
}

impl CAMessage for SearchResponse {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 0x06,
            field_1_data_type: self.port_number,
            field_2_data_count: 0,
            field_3_parameter_1: match self.server_ip {
                None => 0xFFFFFFFFu32,
                Some(ip) => ip.to_bits(),
            },
            field_4_parameter_2: self.search_id,
            payload: match self.protocol_version {
                None => Vec::new(),
                Some(v) => v.to_be_bytes().to_vec(),
            },
        }
        .write(writer)
    }
}

/// Parse a raw buffer representing a search packet into an array of [`Search`] messages.
pub fn parse_search_packet(input: &[u8]) -> Result<Vec<Search>, MessageError> {
    // Starts with a version packet
    let (input, _) = Version::parse(input)?;
    // Then a stream of multiple messages
    let (_, messages) = all_consuming(many0(Search::parse)).parse(input)?;

    Ok(messages)
}

/// Requests creation of channel.
///
/// Server will allocate required resources and return initialized SID. Sent over TCP.
#[derive(Debug)]
pub struct CreateChannel {
    pub client_id: u32,
    pub protocol_version: u32,
    pub channel_name: String,
}

impl Default for CreateChannel {
    fn default() -> Self {
        CreateChannel {
            client_id: 0,
            protocol_version: EPICS_VERSION as u32,
            channel_name: String::default(),
        }
    }
}

impl CreateChannel {
    pub fn respond_failure(&self) -> CreateChannelFailure {
        CreateChannelFailure {
            client_id: self.client_id,
        }
    }
}

impl TryFrom<RawMessage> for CreateChannel {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(18)?;
        Ok(CreateChannel {
            client_id: value.field_3_parameter_1,
            protocol_version: value.field_4_parameter_2,
            channel_name: value.payload_as_string(),
        })
    }
}
impl CAMessage for CreateChannel {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 18,
            field_1_data_type: 0,
            field_2_data_count: 0,
            field_3_parameter_1: self.client_id,
            field_4_parameter_2: self.protocol_version,
            payload: pad_string(&self.channel_name),
        }
        .write(writer)
    }
}

/// Confirming that a [`CreateChannel`] request was successful.
#[derive(Debug)]
pub struct CreateChannelResponse {
    pub data_type: DbrBasicType,
    pub data_count: u32,
    pub client_id: u32,
    pub server_id: u32,
}

impl TryFrom<RawMessage> for CreateChannelResponse {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(18)?;
        Ok(CreateChannelResponse {
            data_type: value.field_1_data_type.try_into().unwrap(),
            data_count: value.field_2_data_count,
            client_id: value.field_3_parameter_1,
            server_id: value.field_4_parameter_2,
        })
    }
}

impl CAMessage for CreateChannelResponse {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 18,
            field_1_data_type: self.data_type as u16,
            field_2_data_count: self.data_count,
            field_3_parameter_1: self.client_id,
            field_4_parameter_2: self.server_id,
            ..Default::default()
        }
        .write(writer)
    }
}

/// Reports that channel creation failed.
///
/// This response is sent to when channel creation in [`CreateChannel`] fails.
#[derive(Debug)]
pub struct CreateChannelFailure {
    pub client_id: u32,
}

impl TryFrom<RawMessage> for CreateChannelFailure {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(26)?;
        Ok(CreateChannelFailure {
            client_id: value.field_3_parameter_1,
        })
    }
}
impl CAMessage for CreateChannelFailure {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 26,
            field_3_parameter_1: self.client_id,
            ..Default::default()
        }
        .write(writer)
    }
}

/// What a client is allowed to do with a PV
#[derive(Debug, Copy, Clone, Default)]
pub enum Access {
    /// Neither reading nor writing
    #[default]
    None = 0,
    /// Only reading, which includes subscribing
    Read = 1,
    /// Only writing
    Write = 2,
    /// Both reading and writing
    ReadWrite = 3,
}

impl Display for Access {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Access::None => "None",
            Access::Read => "Read",
            Access::Write => "Write",
            Access::ReadWrite => "ReadWrite",
        })
    }
}

impl Access {
    /// From the number in a message
    fn from_code(value: u32) -> Result<Self, MessageError> {
        match value {
            0 => Ok(Access::None),
            1 => Ok(Access::Read),
            2 => Ok(Access::Write),
            3 => Ok(Access::ReadWrite),
            _ => Err(MessageError::InvalidField(format!(
                "Invalid AccessRight: {value}"
            ))),
        }
    }
}

/// Notifies of access rights for a channel.
///
/// This value is determined based on host and client name and may
/// change during runtime. Client cannot change access rights nor can it
/// explicitly query its value, so last received value must be stored.
#[derive(Debug)]
pub struct AccessRights {
    pub client_id: u32,
    pub access_rights: Access,
}

impl TryFrom<RawMessage> for AccessRights {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(22)?;
        Ok(Self {
            client_id: value.field_3_parameter_1,
            access_rights: Access::from_code(value.field_4_parameter_2)?,
        })
    }
}

impl CAMessage for AccessRights {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 22,
            field_3_parameter_1: self.client_id,
            field_4_parameter_2: self.access_rights as u32,
            ..Default::default()
        }
        .write(writer)
    }
}

/// Connection verify used by CA_V43.
///
/// Sent over TCP.
#[derive(Default)]
pub struct Echo;

impl TryFrom<RawMessage> for Echo {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(23)?;
        Ok(Echo {})
    }
}

impl CAMessage for Echo {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 23,
            ..Default::default()
        }
        .write(writer)?;
        Ok(())
    }
}

/// Sends local username to virtual circuit peer.
///
/// This name identifies the user and affects access rights.
#[derive(Debug)]
pub struct ClientName {
    pub name: String,
}

impl ClientName {
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
        }
    }
}
impl TryFrom<RawMessage> for ClientName {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(20)?;
        Ok(Self {
            name: value.payload_as_string(),
        })
    }
}

impl CAMessage for ClientName {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 20,
            payload: pad_string(&self.name),
            ..Default::default()
        }
        .write(writer)
    }
}

/// Sends local host name to virtual circuit peer.
///
/// This name can affect access rights in the CA protocol. Sent over TCP.
#[derive(Debug)]
pub struct HostName {
    pub name: String,
}

impl HostName {
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
        }
    }
}

impl TryFrom<RawMessage> for HostName {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(21)?;
        Ok(Self {
            name: value.payload_as_string(),
        })
    }
}
impl CAMessage for HostName {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 21,
            payload: pad_string(&self.name),
            ..Default::default()
        }
        .write(writer)
    }
}

/// Notifies the client that server has disconnected the channel.
///
/// This may be since the channel has been destroyed on server. Sent over TCP.
#[derive(Debug)]
pub struct ServerDisconnect {
    pub client_id: u32,
}
impl TryFrom<RawMessage> for ServerDisconnect {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(27)?;
        Ok(Self {
            client_id: value.field_3_parameter_1,
        })
    }
}
impl CAMessage for ServerDisconnect {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 27,
            field_3_parameter_1: self.client_id,
            ..Default::default()
        }
        .write(writer)
    }
}

/// Enables the server to resume sending updates for this circuit.
///
/// Sent over TCP. This mechanism is used by clients with slow CPU to prevent
/// congestion when they are unable to handle all updates received. Effective
/// automated handling of flow control is beyond the scope of this document.
#[derive(Debug)]
pub struct EventsOn;

impl TryFrom<RawMessage> for EventsOn {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(9)?;
        Ok(Self)
    }
}
impl CAMessage for EventsOn {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 9,
            ..Default::default()
        }
        .write(writer)
    }
}

/// Disables a server from sending subscription updates over this circuit.
///
/// Sent over TCP. This mechanism is used by clients with slow CPU to prevent
/// congestion when they are unable to handle all updates received. Effective
/// automated handling of flow control is beyond the scope of this document.
#[derive(Debug)]
pub struct EventsOff;

impl TryFrom<RawMessage> for EventsOff {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(8)?;
        Ok(Self)
    }
}
impl CAMessage for EventsOff {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 8,
            ..Default::default()
        }
        .write(writer)
    }
}

/// Clears a channel.
///
/// This command will cause server to release the associated channel resources and no
/// longer accept any requests for this SID/CID.
#[derive(Debug)]
pub struct ClearChannel {
    pub server_id: u32,
    pub client_id: u32,
}
impl TryFrom<RawMessage> for ClearChannel {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(12)?;
        Ok(ClearChannel {
            server_id: value.field_3_parameter_1,
            client_id: value.field_4_parameter_2,
        })
    }
}
impl CAMessage for ClearChannel {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 12,
            field_3_parameter_1: self.server_id,
            field_4_parameter_2: self.client_id,
            ..Default::default()
        }
        .write(writer)
    }
}

bitflags! {
    /// Which kinds of change a client wants to be sent when subscribing
    ///
    /// The built-in [`IntercomProvider`](crate::providers::IntercomProvider) ignores this, and
    /// sends every update.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct MonitorMask : u16 {
        /// Value change events are reported. Value changes take into consideration a dead band within which the value changes are not reported.
        const VALUE = 1;
        /// Log events are reported. Similar to DBR_VALUE, DBE_LOG defines a different dead band value that determines frequency of updates.
        const LOG = 2;
        /// Alarm events are reported whenever alarm value of the channel changes.
        const ALARM = 4;
        /// Property events are reported when some metadata value associated with the channel changes. (Introduced in EPICS Base 3.14.11).
        const PROPERTY = 8;
    }
}
impl Default for MonitorMask {
    fn default() -> Self {
        MonitorMask::VALUE
    }
}

/// Creates a subscription on a channel, allowing the client to be notified of changes in value.
///
/// A request will produce at least one response. Sent over TCP.
#[derive(Debug)]
pub struct EventAdd {
    pub data_type: DbrType,
    pub data_count: u32,

    /// Server SID of the channel on which to register this subscription
    pub server_id: u32,
    /// Client ID identifying this subscription
    pub subscription_id: u32,
    pub mask: MonitorMask,
}

impl TryFrom<RawMessage> for EventAdd {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(1)?;
        if value.payload_size() != 16 {
            return Err(MessageError::InvalidField(
                "Payload not 16 bytes".to_string(),
            ));
        }
        let (_, (_, _, _, mask)) = (be_f32::<&[u8], MessageError>, be_f32, be_f32, be_u16)
            .parse(value.payload.as_slice())?;
        Ok(EventAdd {
            data_type: DbrType::try_from(value.field_1_data_type)
                .map_err(|_| MessageError::ErrorResponse(ErrorCondition::BadType))?,
            data_count: value.field_2_data_count,
            server_id: value.field_3_parameter_1,
            subscription_id: value.field_4_parameter_2,
            mask: MonitorMask::from_bits_retain(mask),
        })
    }
}

impl CAMessage for EventAdd {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        let mut payload = vec![0u8; 12];
        let mask: u16 = self.mask.bits();

        payload.extend_from_slice(&mask.to_be_bytes());
        RawMessage {
            command: 1,
            field_1_data_type: self.data_type.into(),
            field_2_data_count: self.data_count,
            field_3_parameter_1: self.server_id,
            field_4_parameter_2: self.subscription_id,
            payload,
        }
        .write(writer)
    }
}

impl EventAdd {
    pub fn respond(&self, value: &Dbr) -> Result<EventAddResponse, ErrorCondition> {
        let (data_count, data) = value
            .convert_to(self.data_type)?
            .to_bytes(NonZeroUsize::new(self.data_count as usize));
        Ok(EventAddResponse {
            data_type: self.data_type,
            data_count: data_count as u32,
            subscription_id: self.subscription_id,
            status_code: ErrorCondition::Normal,
            data,
        })
    }
}

/// Reponse to an [`EventAdd`]
#[derive(Debug)]
pub struct EventAddResponse {
    pub data_type: DbrType,
    pub data_count: u32,

    // /// Server SID of the channel on which to register this subscription
    // pub server_id: u32,
    /// Client ID identifying this subscription
    pub subscription_id: u32,

    pub status_code: ErrorCondition,
    pub data: Vec<u8>,
}

impl TryFrom<RawMessage> for EventAddResponse {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        // println!("{value:?}");
        value.expect_id(1)?;
        Ok(EventAddResponse {
            data_type: DbrType::try_from(value.field_1_data_type)
                .map_err(|_| MessageError::ErrorResponse(ErrorCondition::BadType))?,
            data_count: value.field_2_data_count,
            subscription_id: value.field_4_parameter_2,
            status_code: ErrorCondition::from_code(value.field_3_parameter_1)?,
            data: value.payload,
        })
    }
}

impl CAMessage for EventAddResponse {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 1,
            field_1_data_type: self.data_type.into(),
            field_2_data_count: self.data_count,
            field_3_parameter_1: self.status_code.eca_code(),
            field_4_parameter_2: self.subscription_id,
            payload: self.data.clone(),
        }
        .write(writer)
    }
}

impl EventAddResponse {
    /// Say why there is no value, without ending the subscription
    pub fn failure(
        data_type: DbrType,
        subscription_id: u32,
        status_code: ErrorCondition,
    ) -> EventAddResponse {
        EventAddResponse {
            data_type,
            data_count: 0,
            subscription_id,
            status_code,
            // Clients must ignore this, but take having no data as the end of the subscription
            data: vec![0; 8],
        }
    }

    pub fn cancel(&self, server_sid: u32) -> EventCancel {
        EventCancel {
            data_type: self.data_type,
            data_count: self.data_count,
            server_id: server_sid,
            subscription_id: self.subscription_id,
        }
    }
}

/// Clears event subscription.
///
/// This message will stop event updates for specified channel. Sent over TCP.
#[derive(Debug)]
pub struct EventCancel {
    pub data_type: DbrType,
    pub data_count: u32,

    /// Server SID of the channel on which to cancel this subscription
    pub server_id: u32,
    /// Client ID identifying this subscription
    pub subscription_id: u32,
}

impl TryFrom<RawMessage> for EventCancel {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(2)?;
        if value.payload_size() != 0 {
            return Err(MessageError::InvalidField(
                "Payload present, should be zero".to_string(),
            ));
        }
        Ok(EventCancel {
            data_type: DbrType::try_from(value.field_1_data_type)
                .map_err(|_| MessageError::ErrorResponse(ErrorCondition::BadType))?,
            data_count: value.field_2_data_count,
            server_id: value.field_3_parameter_1,
            subscription_id: value.field_4_parameter_2,
        })
    }
}

impl CAMessage for EventCancel {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 2,
            field_1_data_type: self.data_type.into(),
            field_2_data_count: self.data_count,
            field_3_parameter_1: self.server_id,
            field_4_parameter_2: self.subscription_id,
            ..Default::default()
        }
        .write(writer)
    }
}

impl EventCancel {
    pub fn response(&self) -> EventCancelResponse {
        EventCancelResponse {
            data_type: self.data_type,
            server_id: self.server_id,
            subscription_id: self.subscription_id,
        }
    }
}

#[derive(Debug)]
pub struct EventCancelResponse {
    pub data_type: DbrType,
    /// Server SID of the channel on which to cancel this subscription
    pub server_id: u32,
    /// Client ID identifying this subscription
    pub subscription_id: u32,
}

impl TryFrom<RawMessage> for EventCancelResponse {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(1)?;
        if value.payload_size() != 0 {
            return Err(MessageError::InvalidField(
                "Payload present, should be zero".to_string(),
            ));
        }
        Ok(EventCancelResponse {
            data_type: DbrType::try_from(value.field_1_data_type)
                .map_err(|_| MessageError::ErrorResponse(ErrorCondition::BadType))?,
            server_id: value.field_3_parameter_1,
            subscription_id: value.field_4_parameter_2,
        })
    }
}

impl CAMessage for EventCancelResponse {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 1,
            field_1_data_type: self.data_type.into(),
            field_2_data_count: 0,
            field_3_parameter_1: self.server_id,
            field_4_parameter_2: self.subscription_id,
            ..Default::default()
        }
        .write(writer)
    }
}

/// Read value of a channel.
///
/// Sent over TCP.
#[derive(Debug)]
pub struct ReadNotify {
    pub data_type: DbrType,
    pub data_count: u32,
    pub server_id: u32,
    pub client_ioid: u32,
}

impl ReadNotify {
    pub fn respond(&self, data_count: usize, data: Vec<u8>) -> ReadNotifyResponse {
        ReadNotifyResponse {
            data_type: self.data_type,
            data_count: data_count as u32,
            client_ioid: self.client_ioid,
            status_id: ErrorCondition::Normal.eca_code(),
            data,
        }
    }
}
impl TryFrom<RawMessage> for ReadNotify {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(15)?;
        Ok(ReadNotify {
            data_type: value.field_1_data_type.try_into().map_err(|_| {
                MessageError::InvalidField(format!(
                    "Invalid data type value: {}",
                    value.field_1_data_type
                ))
            })?,
            data_count: value.field_2_data_count,
            server_id: value.field_3_parameter_1,
            client_ioid: value.field_4_parameter_2,
        })
    }
}

impl From<&ReadNotify> for RawMessage {
    fn from(value: &ReadNotify) -> Self {
        RawMessage {
            command: 15,
            field_1_data_type: value.data_type.into(),
            field_2_data_count: value.data_count,
            field_3_parameter_1: value.server_id,
            field_4_parameter_2: value.client_ioid,
            ..Default::default()
        }
    }
}

impl CAMessage for ReadNotify {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage::from(self).write(writer)
    }
}

/// Response to [`ReadNotify`].
#[derive(Debug)]
pub struct ReadNotifyResponse {
    pub data_type: DbrType,
    pub data_count: u32,
    pub status_id: u32,
    pub client_ioid: u32,
    pub data: Vec<u8>,
}

impl From<&ReadNotifyResponse> for RawMessage {
    fn from(value: &ReadNotifyResponse) -> Self {
        RawMessage {
            command: 15,
            field_1_data_type: value.data_type.into(),
            field_2_data_count: value.data_count,
            field_3_parameter_1: value.status_id,
            field_4_parameter_2: value.client_ioid,
            payload: value.data.clone(),
        }
    }
}

impl TryFrom<RawMessage> for ReadNotifyResponse {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(15)?;
        Ok(ReadNotifyResponse {
            data_type: DbrType::try_from(value.field_1_data_type)
                .map_err(|_| MessageError::ErrorResponse(ErrorCondition::BadType))?,
            data_count: value.field_2_data_count,
            status_id: value.field_3_parameter_1,
            client_ioid: value.field_4_parameter_2,
            data: value.payload,
        })
    }
}

impl CAMessage for ReadNotifyResponse {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage::from(self).write(writer)
    }
}

/// Writes new channel value.
///
/// Sent over TCP.
#[derive(Debug, Clone)]
pub struct Write {
    pub data_type: DbrType,
    pub data_count: u32,
    pub server_id: u32,
    pub client_ioid: u32,
    pub data: Vec<u8>,
}

impl From<&Write> for RawMessage {
    fn from(value: &Write) -> Self {
        RawMessage {
            command: 4,
            field_1_data_type: value.data_type.into(),
            field_2_data_count: value.data_count,
            field_3_parameter_1: value.server_id,
            field_4_parameter_2: value.client_ioid,
            payload: value.data.clone(),
        }
    }
}

impl TryFrom<RawMessage> for Write {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(4)?;
        Ok(Write {
            data_type: DbrType::try_from(value.field_1_data_type)
                .map_err(|_| MessageError::ErrorResponse(ErrorCondition::BadType))?,
            data_count: value.field_2_data_count,
            server_id: value.field_3_parameter_1,
            client_ioid: value.field_4_parameter_2,
            data: value.payload,
        })
    }
}

impl CAMessage for Write {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage::from(self).write(writer)
    }
}

#[derive(Debug)]
pub struct WriteNotify {
    pub data_type: DbrType,
    pub data_count: u32,
    pub server_id: u32,
    pub client_ioid: u32,
    pub data: Vec<u8>,
}

impl WriteNotify {
    pub fn respond(&self, status_code: u32) -> WriteNotifyResponse {
        WriteNotifyResponse {
            data_type: self.data_type,
            data_count: self.data_count,
            client_ioid: self.client_ioid,
            status_code,
        }
    }
}

impl From<&WriteNotify> for RawMessage {
    fn from(value: &WriteNotify) -> Self {
        RawMessage {
            command: 19,
            field_1_data_type: value.data_type.into(),
            field_2_data_count: value.data_count,
            field_3_parameter_1: value.server_id,
            field_4_parameter_2: value.client_ioid,
            payload: value.data.clone(),
        }
    }
}

impl TryFrom<RawMessage> for WriteNotify {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(19)?;
        Ok(WriteNotify {
            data_type: DbrType::try_from(value.field_1_data_type)
                .map_err(|_| MessageError::ErrorResponse(ErrorCondition::BadType))?,
            data_count: value.field_2_data_count,
            server_id: value.field_3_parameter_1,
            client_ioid: value.field_4_parameter_2,
            data: value.payload,
        })
    }
}

impl From<Write> for WriteNotify {
    fn from(value: Write) -> Self {
        Self {
            data_type: value.data_type,
            data_count: value.data_count,
            server_id: value.server_id,
            client_ioid: value.client_ioid,
            data: value.data,
        }
    }
}
impl CAMessage for WriteNotify {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage::from(self).write(writer)
    }
}

#[derive(Debug)]
pub struct WriteNotifyResponse {
    pub data_type: DbrType,
    pub data_count: u32,
    pub client_ioid: u32,
    pub status_code: u32,
}

impl From<&WriteNotifyResponse> for RawMessage {
    fn from(value: &WriteNotifyResponse) -> Self {
        RawMessage {
            command: 19,
            field_1_data_type: value.data_type.into(),
            field_2_data_count: value.data_count,
            field_3_parameter_1: value.status_code,
            field_4_parameter_2: value.client_ioid,
            ..Default::default()
        }
    }
}

impl TryFrom<RawMessage> for WriteNotifyResponse {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(19)?;
        Ok(WriteNotifyResponse {
            data_type: DbrType::try_from(value.field_1_data_type)
                .map_err(|_| MessageError::ErrorResponse(ErrorCondition::BadType))?,
            data_count: value.field_2_data_count,
            status_code: value.field_3_parameter_1,
            client_ioid: value.field_4_parameter_2,
        })
    }
}

impl CAMessage for WriteNotifyResponse {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage::from(self).write(writer)
    }
}

enum ErrorSeverity {
    Warning = 0,
    Success = 1,
    Error = 2,
    Info = 3,
    Severe = 4,
    Fatal = 5,
}

/// Possible reasons for a request to fail, which are sent to the client
///
/// These are the codes that CA defines. The ones most likely to be useful in a
/// [`Provider`](crate::Provider) are:
///
/// - [`UnavailInServ`](Self::UnavailInServ) for a PV that it does not have
/// - [`NoRdAccess`](Self::NoRdAccess) and [`NoWtAccess`](Self::NoWtAccess) for something that
///   is not allowed
/// - [`NoConvert`](Self::NoConvert) for a value of the wrong type
/// - [`GetFail`](Self::GetFail) and [`PutFail`](Self::PutFail) for anything else
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum ErrorCondition {
    /// Normal successful completion
    Normal = 0,
    /// Unable to allocate additional dynamic memory
    AllocMem = 6,
    /// The requested data transfer is greater than available memory or EPICS_CA_MAX_ARRAY_BYTES
    TooLarge = 9,
    /// User specified timeout on IO operation expired
    Timeout = 10,
    /// The data type specified is invalid
    BadType = 14,
    /// Channel Access Internal Failure
    Internal = 17,
    /// The requested local DB operation failed
    DblClFail = 18,
    /// Channel read request failed
    GetFail = 19,
    /// Channel write request failed
    PutFail = 20,
    /// Invalid element count requested
    BadCount = 22,
    /// Invalid string
    BadStr = 23,
    /// Virtual circuit disconnect
    Disconn = 24,
    /// Request inappropriate within subscription (monitor) update callback
    EvDisallow = 26,
    /// Bad event subscription (monitor) identifier
    BadMonId = 30,
    /// Invalid event selection mask
    BadMask = 41,
    /// IO operations have completed
    IoDone = 42,
    /// IO operations are in progress
    IoInProgress = 43,
    /// Invalid synchronous group identifier
    BadSyncGrp = 44,
    /// Put callback timed out
    PutCbInProg = 45,
    /// Read access denied
    NoRdAccess = 46,
    /// Write access denied
    NoWtAccess = 47,
    /// Requested feature is no longer supported
    Anachronism = 48,
    /// Empty PV search address list
    NoSearchAddr = 49,
    /// No reasonable data conversion between client and server types
    NoConvert = 50,
    /// Invalid channel identifier
    BadChId = 51,
    /// Invalid function pointer
    BadFuncPtr = 52,
    /// Thread is already attached to a client context
    IsAttached = 53,
    /// Not supported by attached service
    UnavailInServ = 54,
    /// User destroyed channel
    ChanDestroy = 55,
    /// Invalid channel priority
    BadPriority = 56,
    /// Preemptive callback not enabled - additional threads may not join context
    NotThreaded = 57,
    /// Client’s protocol revision does not support transfers exceeding 16k bytes
    Array16kClient = 58,
    /// Virtual circuit connection sequence aborted
    ConnSeqTmo = 59,
    /// Virtual circuit unresponsive
    UnrespTmo = 60,
    // Defunct, which means that they are no longer used by CA
    /// Maximum simultaneous IOC connections exceeded
    MaxIOC = 1,
    /// Unknown internet host
    UknHost = 2,
    /// Unknown internet service
    UknServ = 3,
    /// Unable to allocate a new socket
    Sock = 4,
    /// Unable to connect to internet host or service
    Conn = 5,
    /// Unknown IO channel
    UknChan = 7,
    /// Record field specified inappropriate for channel specified
    UknField = 8,
    /// Sorry, that feature is planned but not supported at this time
    NoSupport = 11,
    /// The supplied string is unusually large
    StrToBig = 12,
    /// The request was ignored because the specified channel is disconnected
    DisconnChid = 13,
    /// Remote Channel not found
    ChIdNotFnd = 15,
    /// Unable to locate all user specified channels
    ChIDRetry = 16,
    /// Channel subscription request failed
    AddFail = 21,
    /// Identical process variable name on multiple servers
    DblChnl = 25,
    /// Database value get for that channel failed during channel search
    BuildGet = 27,
    /// Unable to initialize without the vxWorks VX_FP_TASK task option set
    NeedSFP = 28,
    /// Event queue overflow has prevented first pass event after event add
    OvEVFail = 29,
    /// Remote channel has new network address
    NewAddr = 31,
    /// New or resumed network connection
    NewConn = 32,
    /// Specified task isn’t a member of a CA context
    NoCACtx = 33,
    /// Attempt to use defunct CA feature failed
    Defunct = 34,
    /// The supplied string is empty
    EmptyStr = 35,
    /// Unable to spawn the CA repeater thread- auto reconnect will fail
    NoRepeater = 36,
    /// No channel id match for search reply- search reply ignored
    NoChanMsg = 37,
    /// Resetting dead connection- will try to reconnect
    Dlckrest = 38,
    /// Server (IOC) has fallen behind or is not responding- still waiting
    ServBehind = 39,
    /// No internet interface with broadcast available
    Nocast = 40,
}

impl ErrorCondition {
    fn get_severity(&self) -> ErrorSeverity {
        match self {
            Self::Normal => ErrorSeverity::Success,
            Self::AllocMem => ErrorSeverity::Warning,
            Self::TooLarge => ErrorSeverity::Warning,
            Self::Timeout => ErrorSeverity::Warning,
            Self::BadType => ErrorSeverity::Error,
            Self::Internal => ErrorSeverity::Severe,
            Self::DblClFail => ErrorSeverity::Warning,
            Self::GetFail => ErrorSeverity::Warning,
            Self::PutFail => ErrorSeverity::Warning,
            Self::BadCount => ErrorSeverity::Warning,
            Self::BadStr => ErrorSeverity::Error,
            Self::Disconn => ErrorSeverity::Warning,
            Self::EvDisallow => ErrorSeverity::Error,
            Self::BadMonId => ErrorSeverity::Error,
            Self::BadMask => ErrorSeverity::Error,
            Self::IoDone => ErrorSeverity::Info,
            Self::IoInProgress => ErrorSeverity::Info,
            Self::BadSyncGrp => ErrorSeverity::Error,
            Self::PutCbInProg => ErrorSeverity::Error,
            Self::NoRdAccess => ErrorSeverity::Warning,
            Self::NoWtAccess => ErrorSeverity::Warning,
            Self::Anachronism => ErrorSeverity::Error,
            Self::NoSearchAddr => ErrorSeverity::Warning,
            Self::NoConvert => ErrorSeverity::Warning,
            Self::BadChId => ErrorSeverity::Error,
            Self::BadFuncPtr => ErrorSeverity::Error,
            Self::IsAttached => ErrorSeverity::Warning,
            Self::UnavailInServ => ErrorSeverity::Warning,
            Self::ChanDestroy => ErrorSeverity::Warning,
            Self::BadPriority => ErrorSeverity::Error,
            Self::NotThreaded => ErrorSeverity::Error,
            Self::Array16kClient => ErrorSeverity::Warning,
            Self::ConnSeqTmo => ErrorSeverity::Warning,
            Self::UnrespTmo => ErrorSeverity::Warning,
            Self::MaxIOC => ErrorSeverity::Error,
            Self::UknHost => ErrorSeverity::Error,
            Self::UknServ => ErrorSeverity::Error,
            Self::Sock => ErrorSeverity::Error,
            Self::Conn => ErrorSeverity::Warning,
            Self::UknChan => ErrorSeverity::Warning,
            Self::UknField => ErrorSeverity::Warning,
            Self::NoSupport => ErrorSeverity::Warning,
            Self::StrToBig => ErrorSeverity::Warning,
            Self::DisconnChid => ErrorSeverity::Error,
            Self::ChIdNotFnd => ErrorSeverity::Info,
            Self::ChIDRetry => ErrorSeverity::Info,
            Self::AddFail => ErrorSeverity::Warning,
            Self::DblChnl => ErrorSeverity::Warning,
            Self::BuildGet => ErrorSeverity::Warning,
            Self::NeedSFP => ErrorSeverity::Warning,
            Self::OvEVFail => ErrorSeverity::Warning,
            Self::NewAddr => ErrorSeverity::Warning,
            Self::NewConn => ErrorSeverity::Info,
            Self::NoCACtx => ErrorSeverity::Warning,
            Self::Defunct => ErrorSeverity::Fatal,
            Self::EmptyStr => ErrorSeverity::Warning,
            Self::NoRepeater => ErrorSeverity::Warning,
            Self::NoChanMsg => ErrorSeverity::Warning,
            Self::Dlckrest => ErrorSeverity::Warning,
            Self::ServBehind => ErrorSeverity::Warning,
            Self::Nocast => ErrorSeverity::Warning,
        }
    }
    fn eca_code(&self) -> u32 {
        let val = *self as u32;
        val.shl(3) + (self.get_severity() as u32)
    }
}
impl std::fmt::Display for ErrorCondition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::AllocMem => "Unable to allocate additional dynamic memory",
                Self::Anachronism => "Requested feature is no longer supported",
                Self::Array16kClient =>
                    "Client’s protocol revision does not support transfers exceeding 16k bytes",
                Self::BadChId => "Invalid channel identifier",
                Self::BadCount => "Invalid element count requested",
                Self::BadFuncPtr => "Invalid function pointer",
                Self::BadMask => "Invalid event selection mask",
                Self::BadMonId => "Bad event subscription (monitor) identifier",
                Self::BadPriority => "Invalid channel priority",
                Self::BadStr => "Invalid string",
                Self::BadSyncGrp => "Invalid synchronous group identifier",
                Self::BadType => "The data type specified is invalid",
                Self::ChanDestroy => "User destroyed channel",
                Self::ConnSeqTmo => "Virtual circuit connection sequence aborted",
                Self::DblClFail => "The requested local DB operation failed",
                Self::Disconn => "Virtual circuit disconnect",
                Self::EvDisallow =>
                    "Request inappropriate within subscription (monitor) update callback",
                Self::GetFail => "Channel read request failed",
                Self::Internal => "Channel Access Internal Failure",
                Self::IoDone => "IO operations have completed",
                Self::IoInProgress => "IO operations are in progress",
                Self::IsAttached => "Thread is already attached to a client context",
                Self::NoConvert => "No reasonable data conversion between client and server types",
                Self::NoRdAccess => "Read access denied",
                Self::Normal => "Normal successful completion",
                Self::NoSearchAddr => "Empty PV search address list",
                Self::NotThreaded =>
                    "Preemptive callback not enabled - additional threads may not join context",
                Self::NoWtAccess => "Write access denied",
                Self::PutCbInProg => "Put callback timed out",
                Self::PutFail => "Channel write request failed",
                Self::Timeout => "User specified timeout on IO operation expired",
                Self::TooLarge =>
                    "The requested data transfer is greater than available memory or EPICS_CA_MAX_ARRAY_BYTES",
                Self::UnavailInServ => "Not supported by attached service",
                Self::UnrespTmo => "Virtual circuit unresponsive",
                Self::MaxIOC => "Maximum simultaneous IOC connections exceeded",
                Self::UknHost => "Unknown internet host",
                Self::UknServ => "Unknown internet service",
                Self::Sock => "Unable to allocate a new socket",
                Self::Conn => "Unable to connect to internet host or service",
                Self::UknChan => "Unknown IO channel",
                Self::UknField => "Record field specified inappropriate for channel specified",
                Self::NoSupport => "Sorry, that feature is planned but not supported at this time",
                Self::StrToBig => "The supplied string is unusually large",
                Self::DisconnChid =>
                    "The request was ignored because the specified channel is disconnected",
                Self::ChIdNotFnd => "Remote Channel not found",
                Self::ChIDRetry => "Unable to locate all user specified channels",
                Self::AddFail => "Channel subscription request failed",
                Self::DblChnl => "Identical process variable name on multiple servers",
                Self::BuildGet =>
                    "Database value get for that channel failed during channel search",
                Self::NeedSFP =>
                    "Unable to initialize without the vxWorks VX_FP_TASK task option set",
                Self::OvEVFail =>
                    "Event queue overflow has prevented first pass event after event add",
                Self::NewAddr => "Remote channel has new network address",
                Self::NewConn => "New or resumed network connection",
                Self::NoCACtx => "Specified task isn’t a member of a CA context",
                Self::Defunct => "Attempt to use defunct CA feature failed",
                Self::EmptyStr => "The supplied string is empty",
                Self::NoRepeater =>
                    "Unable to spawn the CA repeater thread- auto reconnect will fail",
                Self::NoChanMsg => "No channel id match for search reply- search reply ignored",
                Self::Dlckrest => "Resetting dead connection- will try to reconnect",
                Self::ServBehind =>
                    "Server (IOC) has fallen behind or is not responding- still waiting",
                Self::Nocast => "No internet interface with broadcast available",
            }
        )
    }
}

impl ErrorCondition {
    /// From the number in a message
    fn from_code(value: u32) -> Result<Self, MessageError> {
        match value.shr(3) {
            x if x == Self::Normal as u32 => Ok(Self::Normal),
            x if x == Self::AllocMem as u32 => Ok(Self::AllocMem),
            x if x == Self::TooLarge as u32 => Ok(Self::TooLarge),
            x if x == Self::Timeout as u32 => Ok(Self::Timeout),
            x if x == Self::BadType as u32 => Ok(Self::BadType),
            x if x == Self::Internal as u32 => Ok(Self::Internal),
            x if x == Self::DblClFail as u32 => Ok(Self::DblClFail),
            x if x == Self::GetFail as u32 => Ok(Self::GetFail),
            x if x == Self::PutFail as u32 => Ok(Self::PutFail),
            x if x == Self::BadCount as u32 => Ok(Self::BadCount),
            x if x == Self::BadStr as u32 => Ok(Self::BadStr),
            x if x == Self::Disconn as u32 => Ok(Self::Disconn),
            x if x == Self::EvDisallow as u32 => Ok(Self::EvDisallow),
            x if x == Self::BadMonId as u32 => Ok(Self::BadMonId),
            x if x == Self::BadMask as u32 => Ok(Self::BadMask),
            x if x == Self::IoDone as u32 => Ok(Self::IoDone),
            x if x == Self::IoInProgress as u32 => Ok(Self::IoInProgress),
            x if x == Self::BadSyncGrp as u32 => Ok(Self::BadSyncGrp),
            x if x == Self::PutCbInProg as u32 => Ok(Self::PutCbInProg),
            x if x == Self::NoRdAccess as u32 => Ok(Self::NoRdAccess),
            x if x == Self::NoWtAccess as u32 => Ok(Self::NoWtAccess),
            x if x == Self::Anachronism as u32 => Ok(Self::Anachronism),
            x if x == Self::NoSearchAddr as u32 => Ok(Self::NoSearchAddr),
            x if x == Self::NoConvert as u32 => Ok(Self::NoConvert),
            x if x == Self::BadChId as u32 => Ok(Self::BadChId),
            x if x == Self::BadFuncPtr as u32 => Ok(Self::BadFuncPtr),
            x if x == Self::IsAttached as u32 => Ok(Self::IsAttached),
            x if x == Self::UnavailInServ as u32 => Ok(Self::UnavailInServ),
            x if x == Self::ChanDestroy as u32 => Ok(Self::ChanDestroy),
            x if x == Self::BadPriority as u32 => Ok(Self::BadPriority),
            x if x == Self::NotThreaded as u32 => Ok(Self::NotThreaded),
            x if x == Self::Array16kClient as u32 => Ok(Self::Array16kClient),
            x if x == Self::ConnSeqTmo as u32 => Ok(Self::ConnSeqTmo),
            x if x == Self::UnrespTmo as u32 => Ok(Self::UnrespTmo),
            x if x == Self::MaxIOC as u32 => Ok(Self::MaxIOC),
            x if x == Self::UknHost as u32 => Ok(Self::UknHost),
            x if x == Self::UknServ as u32 => Ok(Self::UknServ),
            x if x == Self::Sock as u32 => Ok(Self::Sock),
            x if x == Self::Conn as u32 => Ok(Self::Conn),
            x if x == Self::UknChan as u32 => Ok(Self::UknChan),
            x if x == Self::UknField as u32 => Ok(Self::UknField),
            x if x == Self::NoSupport as u32 => Ok(Self::NoSupport),
            x if x == Self::StrToBig as u32 => Ok(Self::StrToBig),
            x if x == Self::DisconnChid as u32 => Ok(Self::DisconnChid),
            x if x == Self::ChIdNotFnd as u32 => Ok(Self::ChIdNotFnd),
            x if x == Self::ChIDRetry as u32 => Ok(Self::ChIDRetry),
            x if x == Self::AddFail as u32 => Ok(Self::AddFail),
            x if x == Self::DblChnl as u32 => Ok(Self::DblChnl),
            x if x == Self::BuildGet as u32 => Ok(Self::BuildGet),
            x if x == Self::NeedSFP as u32 => Ok(Self::NeedSFP),
            x if x == Self::OvEVFail as u32 => Ok(Self::OvEVFail),
            x if x == Self::NewAddr as u32 => Ok(Self::NewAddr),
            x if x == Self::NewConn as u32 => Ok(Self::NewConn),
            x if x == Self::NoCACtx as u32 => Ok(Self::NoCACtx),
            x if x == Self::Defunct as u32 => Ok(Self::Defunct),
            x if x == Self::EmptyStr as u32 => Ok(Self::EmptyStr),
            x if x == Self::NoRepeater as u32 => Ok(Self::NoRepeater),
            x if x == Self::NoChanMsg as u32 => Ok(Self::NoChanMsg),
            x if x == Self::Dlckrest as u32 => Ok(Self::Dlckrest),
            x if x == Self::ServBehind as u32 => Ok(Self::ServBehind),
            x if x == Self::Nocast as u32 => Ok(Self::Nocast),
            _ => Err(MessageError::InvalidField(format!(
                "ErrorCondition {value} unrecognised"
            ))),
        }
    }
}

/// Sends error message and code.
///
/// This message is only sent from server to client in response to any request
/// that fails and does not include error code in response. This applies to all
/// asynchronous commands. Error message will contain a copy of original
/// request and textual description of the error. Sent over UDP.
#[derive(Debug)]
pub struct ECAError {
    pub error_message: String,
    pub client_id: u32,
    pub condition: ErrorCondition,
    pub original_request: MessageHeader,
}

impl ECAError {
    pub fn new(condition: ErrorCondition, client_id: u32, original_request: Message) -> ECAError {
        let header = MessageHeader::parse(original_request.as_bytes().as_slice())
            .unwrap()
            .1;

        ECAError {
            error_message: format!("{condition}"),
            client_id,
            condition,
            original_request: header,
        }
    }
}

impl TryFrom<&RawMessage> for ECAError {
    type Error = MessageError;
    fn try_from(value: &RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(11)?;

        let (i, header) = MessageHeader::parse(value.payload.as_slice())?;

        Ok(ECAError {
            client_id: value.field_3_parameter_1,
            condition: ErrorCondition::from_code(value.field_4_parameter_2)?,
            original_request: header,
            error_message: padded_string(i.len())(i)?.1,
        })
    }
}
impl TryFrom<RawMessage> for ECAError {
    type Error = MessageError;
    fn try_from(value: RawMessage) -> Result<Self, Self::Error> {
        value.expect_id(11)?;

        let (i, header) = MessageHeader::parse(value.payload.as_slice())?;

        Ok(ECAError {
            client_id: value.field_3_parameter_1,
            condition: ErrorCondition::from_code(value.field_4_parameter_2)?,
            original_request: header,
            error_message: padded_string(i.len())(i)?.1,
        })
    }
}

impl CAMessage for ECAError {
    fn write<W: io::Write>(&self, writer: &mut W) -> io::Result<()> {
        RawMessage {
            command: 11,
            field_1_data_type: 0,
            field_2_data_count: 0,
            field_3_parameter_1: self.client_id,
            field_4_parameter_2: self.condition.eca_code(),
            payload: self.original_request.as_bytes().to_vec(),
        }
        .write(writer)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Seek};

    #[test]
    fn parse_beacon() {
        let raw_beacon = b"\x00\x0d\x00\x00\x00\x0d\x92\x32\x00\x06\xde\xde\xac\x17\x7c\xcf";
        // let mut reader = Cursor::new(raw_beacon);
        // let beacon: CA_PROTO_RSRV_IS_UP = reader.read_be().unwrap();
        let beacon: RsrvIsUp = RawMessage::parse(raw_beacon).unwrap().1.try_into().unwrap();
        assert_eq!(beacon.server_port, 37426);
        assert_eq!(beacon.beacon_id, 450270);
        assert_eq!(
            beacon.server_ip,
            Some("172.23.124.207".parse::<Ipv4Addr>().unwrap())
        );
        println!("Beacon: {beacon:?}");

        // Now try converting it back
        let mut writer = Cursor::new(Vec::new());
        beacon.write(&mut writer).unwrap();
        assert_eq!(writer.stream_position().unwrap(), 16);
        assert_eq!(writer.into_inner(), raw_beacon);
    }
    #[test]
    fn parse_version() {
        let raw = b"\x00\x00\x00\x00\x00\x01\x00\x0d\x00\x00\x00\x00\x00\x00\x00\x00";
        // let mut reader = Cursor::new(raw);
        let ver = all_consuming(Version::parse).parse(raw).unwrap().1;
        println!("Version: {ver:?}");
        assert_eq!(ver.priority, 1);
        let bytes = ver.as_bytes();
        assert_eq!(bytes.len(), 16);
        assert_eq!(bytes, raw);
    }

    #[test]
    fn parse_search() {
        let raw = b"\x00\x06\x00 \x00\x05\x00\r\x00\x00\x00\x01\x00\x00\x00\x01ME02P-MO-ALIGN-01:Z:TEMPAAAAAAA\x00";
        let search = all_consuming(Search::parse).parse(raw).unwrap().1;
        assert_eq!(search.channel_name, "ME02P-MO-ALIGN-01:Z:TEMPAAAAAAA");
        assert!(!search.should_reply);
        assert_eq!(search.search_id, 1);
        // Check parsing something that isn't a search
        let raw = b"\x00\x00\x00 \x00\x05\x00\r\x00\x00\x00\x01\x00";
        assert!(Search::parse(raw).is_err());

        // Try responding
        let response = search.respond(None, 12345, true).as_bytes();
        assert!(!response.is_empty());
        let raw_response = RawMessage::parse(response.as_slice()).unwrap().1;
        println!("Raw result: {raw_response:?}");

        // let raw = []
        // Saw this fail?
        let raw = [
            0x0u8, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0xd, 0x0, 0x0, 0x0, 0x5, 0x0, 0x0, 0x0, 0x0,
            0x0u8, 0x6, 0x0, 0x8, 0x0, 0x5, 0x0, 0xd, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x1, 0x73,
            0x6f, 0x6d, 0x65, 0x0, 0x0, 0x0, 0x0,
        ];
        parse_search_packet(&raw).unwrap();
    }

    /// Everything a server can send must be recognised by its real command ID
    #[test]
    fn parse_create_channel_failure() {
        let bytes = CreateChannelFailure { client_id: 7 }.as_bytes();
        assert_eq!(bytes[..2], [0, 26]);
        let messages = ClientMessage::parse_many(&bytes).unwrap();
        assert!(matches!(
            messages[..],
            [ClientMessage::CreateChannelFailure(CreateChannelFailure {
                client_id: 7
            })]
        ));
        let messages = Message::parse_many_client_messages(&bytes).unwrap();
        assert!(matches!(messages[..], [Message::CreateChannelFailure(_)]));
    }

    /// A payload or data count too big for 16 bits needs the extended header
    fn large_message() -> (RawMessage, Vec<u8>) {
        let message = RawMessage {
            command: 15,
            field_1_data_type: 4,
            field_2_data_count: 70_000,
            field_3_parameter_1: 1,
            field_4_parameter_2: 2,
            payload: (0..70_000u32).map(|i| i as u8).collect(),
        };
        let bytes = message.as_bytes();
        (message, bytes)
    }

    fn assert_same(got: &RawMessage, want: &RawMessage) {
        let fields = |m: &RawMessage| {
            (
                m.command,
                m.field_1_data_type,
                m.field_2_data_count,
                m.field_3_parameter_1,
                m.field_4_parameter_2,
            )
        };
        assert_eq!(fields(got), fields(want));
        assert!(got.payload == want.payload, "payloads differ");
    }

    #[test]
    fn extended_header_layout() {
        let (message, bytes) = large_message();
        let header = [
            0, 15, 0xFF, 0xFF, 0, 4, 0, 0, // Command, marker, data type, zero
            0, 0, 0, 1, 0, 0, 0, 2, // Parameters
            0, 1, 0x11, 0x70, 0, 1, 0x11, 0x70, // Payload size, data count
        ];
        assert_eq!(bytes[..24], header);
        assert_eq!(bytes.len(), 24 + 70_000);
        assert_eq!(MessageHeader::from(&message).header_size(), 24);
        assert_same(&RawMessage::parse(&bytes).unwrap().1, &message);
    }

    /// Large messages, and whatever follows them, survive every way of reading
    #[tokio::test]
    async fn read_large_messages() {
        let (message, mut bytes) = large_message();
        bytes.extend(Message::Echo.as_bytes());

        let mut source = bytes.as_slice();
        assert_same(&RawMessage::read(&mut source).await.unwrap(), &message);
        assert_eq!(RawMessage::read(&mut source).await.unwrap().command, 23);

        // Arriving a piece at a time, as from a socket
        let mut buffer = BytesMut::new();
        let mut decoded = Vec::new();
        for chunk in bytes.chunks(1000) {
            buffer.extend_from_slice(chunk);
            while let Some(message) = RawMessageDecoder.decode(&mut buffer).unwrap() {
                decoded.push(message);
            }
        }
        assert_eq!(decoded.len(), 2);
        assert_same(&decoded[0], &message);
        assert_eq!(decoded[1].command, 23);
    }

    /// We know where a bad message ends, so it should not stop us reading more
    #[test]
    fn decoder_skips_bad_messages() {
        let unknown = RawMessage {
            command: 999,
            payload: vec![1; 8],
            ..Default::default()
        };
        // Valid command, but this is not one of the access rights
        let invalid = RawMessage {
            command: 22,
            field_4_parameter_2: 77,
            ..Default::default()
        };
        let mut buffer = BytesMut::new();
        // An update to a subscription, with a status code that does not exist
        let status = RawMessage {
            command: 1,
            field_1_data_type: 5,
            field_2_data_count: 1,
            field_3_parameter_1: 0xFFFF,
            payload: vec![0; 8],
            ..Default::default()
        };
        buffer.extend(unknown.as_bytes());
        buffer.extend(invalid.as_bytes());
        buffer.extend(status.as_bytes());
        buffer.extend(Message::Echo.as_bytes());
        let message = ClientMessage::default().decode(&mut buffer).unwrap();
        assert!(matches!(message, Some(ClientMessage::Echo)));
        assert!(buffer.is_empty());
    }
}
