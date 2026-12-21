//! MQTT 5 and MQTT 3.1.1 behind one interface.
//!
//! rumqttc has a client for each protocol version. They work the same way (an `AsyncClient`
//! that queues requests, an `EventLoop` that reports what it sent and received, and an
//! `MqttState` with the same quirks), but with separate types. The publisher and the subscriber
//! talk to these wrappers instead, so one implementation serves both. What MQTT 3.1.1 lacks
//! (reason codes, properties, the broker's limits) simply never shows up in its events.

use bytes::Bytes;
use laravel::{Error, Result};
use rumqttc::Outgoing;
use rumqttc::v5::mqttbytes::v5 as v5_packets;

use crate::connection::Outbound;
use crate::{ConnectionConfig, Message, Protocol, QoS};

/// What a connection is for.
#[derive(Clone, Copy)]
pub(crate) enum Role {
    /// Publishing, with up to `in_flight` unacknowledged messages.
    Publisher { in_flight: u16 },
    /// Subscribing: manual acknowledgements, a Last Will, maybe a persistent session.
    Subscriber,
}

/// How the broker settled a publish: `Err((reason, detail))` when it rejected it. MQTT 3.1.1
/// has no way to reject a publish, so there it's always `Ok`.
pub(crate) type Outcome = std::result::Result<(), (String, Option<String>)>;

/// Open a client and its event loop. Nothing connects until the event loop is polled.
pub(crate) fn open(
    config: &ConnectionConfig,
    client_id: &str,
    role: Role,
    capacity: usize,
) -> Result<(Client, Events)> {
    let subscriber = matches!(role, Role::Subscriber);

    match config.protocol {
        Protocol::V5 => {
            let mut options = config.options_v5(client_id, subscriber)?;

            if let Role::Publisher { in_flight } = role {
                options.set_outgoing_inflight_upper_limit(in_flight);
            }

            let (client, events) = rumqttc::v5::AsyncClient::new(options, capacity);

            Ok((Client::V5(client), Events::V5(Box::new(events))))
        }
        Protocol::V311 => {
            let (mut options, network) = config.options_v311(client_id, subscriber)?;

            if let Role::Publisher { in_flight } = role {
                options.set_inflight(in_flight);
            }

            let (client, mut events) = rumqttc::AsyncClient::new(options, capacity);
            events.set_network_options(network);

            Ok((Client::V311(client), Events::V311(Box::new(events))))
        }
    }
}

/// Queues requests for the event loop.
#[derive(Clone)]
pub(crate) enum Client {
    V5(rumqttc::v5::AsyncClient),
    V311(rumqttc::AsyncClient),
}

impl Client {
    /// Queue a publish without waiting; `false` if the queue is closed (or full).
    pub(crate) fn try_publish(&self, message: &Outbound) -> bool {
        match self {
            Self::V5(client) => client
                .try_publish_with_properties(
                    message.topic.clone(),
                    message.qos.to_rumqttc(),
                    message.retain,
                    message.payload.clone(),
                    message.properties.clone(),
                )
                .is_ok(),
            Self::V311(client) => client
                .try_publish(
                    message.topic.clone(),
                    message.qos.to_v311(),
                    message.retain,
                    message.payload.to_vec(),
                )
                .is_ok(),
        }
    }

    /// Queue a SUBSCRIBE to `filters` at `qos`.
    pub(crate) fn try_subscribe(&self, filters: &[String], qos: QoS) -> Result<()> {
        let queued = match self {
            Self::V5(client) => client
                .try_subscribe_many(
                    filters
                        .iter()
                        .map(|filter| v5_packets::Filter::new(filter.clone(), qos.to_rumqttc())),
                )
                .map_err(|error| error.to_string()),
            Self::V311(client) => client
                .try_subscribe_many(
                    filters
                        .iter()
                        .map(|filter| rumqttc::SubscribeFilter::new(filter.clone(), qos.to_v311())),
                )
                .map_err(|error| error.to_string()),
        };

        queued.map_err(|error| Error::msg(format!("couldn't queue the MQTT subscribe: {error}")))
    }

    /// Queue the acknowledgement of a received message.
    pub(crate) async fn ack(&self, received: &Received) -> Result<()> {
        let queued = match (self, received) {
            (Self::V5(client), Received::V5(publish)) => {
                client.ack(publish).await.map_err(|error| error.to_string())
            }
            (Self::V311(client), Received::V311(publish)) => {
                client.ack(publish).await.map_err(|error| error.to_string())
            }
            _ => Ok(()),
        };

        queued.map_err(Error::msg)
    }

    /// Queue a DISCONNECT without waiting.
    pub(crate) fn try_disconnect(&self) {
        let _ = match self {
            Self::V5(client) => client.try_disconnect().map_err(|_| ()),
            Self::V311(client) => client.try_disconnect().map_err(|_| ()),
        };
    }

    /// Queue a DISCONNECT, waiting for room in the queue; `false` if the queue is closed.
    pub(crate) async fn disconnect(&self) -> bool {
        match self {
            Self::V5(client) => client.disconnect().await.is_ok(),
            Self::V311(client) => client.disconnect().await.is_ok(),
        }
    }
}

/// The event loop: connects, sends what the client queued, and reports what happened.
pub(crate) enum Events {
    V5(Box<rumqttc::v5::EventLoop>),
    V311(Box<rumqttc::EventLoop>),
}

impl Events {
    /// The next event. After an error, the next poll reconnects.
    pub(crate) async fn poll(&mut self) -> std::result::Result<WireEvent, WireError> {
        match self {
            Self::V5(events) => events
                .poll()
                .await
                .map(from_v5)
                .map_err(|error| WireError::V5(Box::new(error))),
            Self::V311(events) => events
                .poll()
                .await
                .map(from_v311)
                .map_err(|error| WireError::V311(Box::new(error))),
        }
    }

    /// Events rumqttc has queued but not yet returned (it reads several packets at a time).
    pub(crate) fn take_buffered(&mut self) -> Vec<WireEvent> {
        match self {
            Self::V5(events) => events.state.events.drain(..).map(from_v5).collect(),
            Self::V311(events) => events.state.events.drain(..).map(from_v311).collect(),
        }
    }

    /// Mark every packet id as a QoS 2 message we received, so a PUBREL the broker resends for a
    /// message from an earlier connection (or process) gets its PUBCOMP. rumqttc otherwise
    /// treats it as a protocol error and drops the connection, every time, which breaks a
    /// persistent QoS 2 session for good. rumqttc forgets these on every reconnect, so this runs
    /// before each one. With manual acknowledgements, a QoS 2 publish fed to the state only
    /// records its packet id (and an event, dropped here).
    pub(crate) fn expect_releases(&mut self) {
        match self {
            Self::V5(events) => {
                for pkid in 1..=u16::MAX {
                    let mut publish = v5_packets::Publish::new(
                        "$",
                        rumqttc::v5::mqttbytes::QoS::ExactlyOnce,
                        Bytes::new(),
                        None,
                    );
                    publish.pkid = pkid;
                    let _ = events
                        .state
                        .handle_incoming_packet(v5_packets::Packet::Publish(publish));
                    events.state.events.pop_back();
                }
            }
            Self::V311(events) => {
                for pkid in 1..=u16::MAX {
                    let mut publish =
                        rumqttc::Publish::new("$", rumqttc::QoS::ExactlyOnce, Vec::new());
                    publish.pkid = pkid;
                    let _ = events
                        .state
                        .handle_incoming_packet(rumqttc::Packet::Publish(publish));
                    events.state.events.pop_back();
                }
            }
        }
    }
}

/// What the event loop reports, in protocol-neutral terms.
pub(crate) enum WireEvent {
    /// The broker accepted the connection. The limits are MQTT 5 only.
    ConnAck {
        session_present: bool,
        max_packet: Option<u32>,
        receive_max: Option<u16>,
    },
    /// A message arrived.
    Publish(Received),
    /// A QoS 1 publish was acknowledged.
    PubAck { pkid: u16, outcome: Outcome },
    /// A QoS 2 publish was received by the broker (first acknowledgement).
    PubRec { pkid: u16, outcome: Outcome },
    /// A QoS 2 publish was completed (second acknowledgement).
    PubComp { pkid: u16, outcome: Outcome },
    /// The broker answered a SUBSCRIBE: one result per filter, in order.
    SubAck(Vec<std::result::Result<(), String>>),
    /// Any other packet from the broker.
    OtherIncoming,
    /// A publish was handed to the socket with this packet id (0 for QoS 0).
    Sent(u16),
    /// The next publish is held back until this packet id is free.
    AwaitAck(u16),
    /// The DISCONNECT went out.
    SentDisconnect,
    /// Anything else we sent.
    OtherOutgoing,
}

impl WireEvent {
    /// Whether the broker sent something.
    pub(crate) fn is_incoming(&self) -> bool {
        !matches!(
            self,
            Self::Sent(_) | Self::AwaitAck(_) | Self::SentDisconnect | Self::OtherOutgoing
        )
    }
}

fn from_v5(event: rumqttc::v5::Event) -> WireEvent {
    use rumqttc::v5::Event;
    use v5_packets::{Packet, PubAckReason, PubCompReason, PubRecReason, SubscribeReasonCode};

    match event {
        Event::Incoming(Packet::ConnAck(ack)) => {
            let properties = ack.properties.as_ref();
            WireEvent::ConnAck {
                session_present: ack.session_present,
                max_packet: properties.and_then(|properties| properties.max_packet_size),
                receive_max: properties.and_then(|properties| properties.receive_max),
            }
        }
        Event::Incoming(Packet::Publish(publish)) => WireEvent::Publish(Received::V5(publish)),
        Event::Incoming(Packet::PubAck(ack)) => WireEvent::PubAck {
            pkid: ack.pkid,
            outcome: match ack.reason {
                PubAckReason::Success | PubAckReason::NoMatchingSubscribers => Ok(()),
                reason => Err((
                    format!("{reason:?}"),
                    ack.properties
                        .and_then(|properties| properties.reason_string),
                )),
            },
        },
        Event::Incoming(Packet::PubRec(rec)) => WireEvent::PubRec {
            pkid: rec.pkid,
            outcome: match rec.reason {
                PubRecReason::Success | PubRecReason::NoMatchingSubscribers => Ok(()),
                reason => Err((
                    format!("{reason:?}"),
                    rec.properties
                        .and_then(|properties| properties.reason_string),
                )),
            },
        },
        Event::Incoming(Packet::PubComp(comp)) => WireEvent::PubComp {
            pkid: comp.pkid,
            outcome: match comp.reason {
                PubCompReason::Success => Ok(()),
                reason => Err((format!("{reason:?}"), None)),
            },
        },
        Event::Incoming(Packet::SubAck(ack)) => WireEvent::SubAck(
            ack.return_codes
                .iter()
                .map(|code| match code {
                    SubscribeReasonCode::Success(_) => Ok(()),
                    code => Err(format!("{code:?}")),
                })
                .collect(),
        ),
        Event::Incoming(_) => WireEvent::OtherIncoming,
        Event::Outgoing(outgoing) => from_outgoing(outgoing),
    }
}

fn from_v311(event: rumqttc::Event) -> WireEvent {
    use rumqttc::{Event, Packet, SubscribeReasonCode};

    match event {
        Event::Incoming(Packet::ConnAck(ack)) => WireEvent::ConnAck {
            session_present: ack.session_present,
            max_packet: None,
            receive_max: None,
        },
        Event::Incoming(Packet::Publish(publish)) => WireEvent::Publish(Received::V311(publish)),
        Event::Incoming(Packet::PubAck(ack)) => WireEvent::PubAck {
            pkid: ack.pkid,
            outcome: Ok(()),
        },
        Event::Incoming(Packet::PubRec(rec)) => WireEvent::PubRec {
            pkid: rec.pkid,
            outcome: Ok(()),
        },
        Event::Incoming(Packet::PubComp(comp)) => WireEvent::PubComp {
            pkid: comp.pkid,
            outcome: Ok(()),
        },
        Event::Incoming(Packet::SubAck(ack)) => WireEvent::SubAck(
            ack.return_codes
                .iter()
                .map(|code| match code {
                    SubscribeReasonCode::Success(_) => Ok(()),
                    SubscribeReasonCode::Failure => Err("Failure".to_owned()),
                })
                .collect(),
        ),
        Event::Incoming(_) => WireEvent::OtherIncoming,
        Event::Outgoing(outgoing) => from_outgoing(outgoing),
    }
}

fn from_outgoing(outgoing: Outgoing) -> WireEvent {
    match outgoing {
        Outgoing::Publish(pkid) => WireEvent::Sent(pkid),
        Outgoing::AwaitAck(pkid) => WireEvent::AwaitAck(pkid),
        Outgoing::Disconnect => WireEvent::SentDisconnect,
        _ => WireEvent::OtherOutgoing,
    }
}

/// A message as it arrived, kept for its acknowledgement.
pub(crate) enum Received {
    V5(v5_packets::Publish),
    V311(rumqttc::Publish),
}

impl Received {
    pub(crate) fn qos(&self) -> QoS {
        match self {
            Self::V5(publish) => QoS::from_rumqttc(publish.qos),
            Self::V311(publish) => QoS::from_v311(publish.qos),
        }
    }

    pub(crate) fn payload_len(&self) -> usize {
        match self {
            Self::V5(publish) => publish.payload.len(),
            Self::V311(publish) => publish.payload.len(),
        }
    }

    pub(crate) fn message(&self) -> Message {
        match self {
            Self::V5(publish) => Message::from_publish(publish),
            Self::V311(publish) => Message::from_v311(publish),
        }
    }
}

/// Why the connection failed or closed.
pub(crate) enum WireError {
    V5(Box<rumqttc::v5::ConnectionError>),
    V311(Box<rumqttc::ConnectionError>),
}

impl WireError {
    /// The error worded for the application, the same way whichever timeout fired first.
    /// `connected`: whether the broker ever accepted this connection.
    pub(crate) fn describe(
        &self,
        broker: &str,
        config: &ConnectionConfig,
        connected: bool,
    ) -> Error {
        let error = self.describe_error(broker, config);

        // A broker that only speaks MQTT 3.1.1 refuses an MQTT 5 CONNECT, or just hangs up.
        let wrong_protocol = match self {
            Self::V5(error) => matches!(
                **error,
                rumqttc::v5::ConnectionError::ConnectionRefused(
                    v5_packets::ConnectReturnCode::UnsupportedProtocolVersion
                )
            ),
            Self::V311(_) => false,
        };

        if !connected && config.protocol == Protocol::V5 && (wrong_protocol || self.hung_up()) {
            return Error::msg(format!(
                "{error} (the broker hung up before accepting the connection: check the port and TLS settings, and if the broker only speaks MQTT 3.1.1, set `protocol` / MQTT_PROTOCOL=3.1.1)"
            ));
        }

        error
    }

    /// The broker closed or reset the connection (as opposed to refusing it, or not being there).
    fn hung_up(&self) -> bool {
        use std::io::ErrorKind::{BrokenPipe, ConnectionReset, UnexpectedEof};

        let io = |error: &std::io::Error| {
            matches!(error.kind(), ConnectionReset | UnexpectedEof | BrokenPipe)
        };

        match self {
            Self::V5(error) => match error.as_ref() {
                rumqttc::v5::ConnectionError::MqttState(
                    rumqttc::v5::StateError::ConnectionAborted,
                ) => true,
                rumqttc::v5::ConnectionError::Io(error)
                | rumqttc::v5::ConnectionError::MqttState(
                    rumqttc::v5::StateError::Io(error)
                    | rumqttc::v5::StateError::Deserialization(rumqttc::v5::mqttbytes::Error::Io(
                        error,
                    )),
                ) => io(error),
                _ => false,
            },
            Self::V311(_) => false,
        }
    }

    fn describe_error(&self, broker: &str, config: &ConnectionConfig) -> Error {
        use rumqttc::v5::{ConnectionError as V5Error, StateError as V5State};
        use rumqttc::{ConnectionError as V311Error, StateError as V311State};

        let timed_out = || {
            Error::msg(format!(
                "the MQTT broker at {broker} didn't respond within {:?}",
                config.timeout
            ))
        };
        let refused = |code: &dyn std::fmt::Debug| {
            Error::msg(format!(
                "the MQTT broker at {broker} refused the connection: {code:?}"
            ))
        };
        let failed = |error: &dyn std::fmt::Display| {
            Error::msg(format!(
                "the connection to the MQTT broker at {broker} failed: {error}"
            ))
        };

        match self {
            Self::V5(error) => match error.as_ref() {
                V5Error::Timeout(_) => timed_out(),
                V5Error::ConnectionRefused(code) => refused(code),
                V5Error::MqttState(V5State::ServerDisconnect {
                    reason_code,
                    reason_string,
                }) => {
                    let detail = reason_string
                        .as_ref()
                        .map(|detail| format!(" ({detail})"))
                        .unwrap_or_default();
                    Error::msg(format!(
                        "the MQTT broker at {broker} closed the connection: {reason_code:?}{detail}"
                    ))
                }
                V5Error::Io(error)
                | V5Error::MqttState(
                    V5State::Io(error)
                    | V5State::Deserialization(rumqttc::v5::mqttbytes::Error::Io(error)),
                ) => failed(error),
                error => failed(error),
            },
            Self::V311(error) => match error.as_ref() {
                V311Error::NetworkTimeout => timed_out(),
                V311Error::ConnectionRefused(code) => refused(code),
                V311Error::Io(error)
                | V311Error::MqttState(
                    V311State::Io(error)
                    | V311State::Deserialization(rumqttc::mqttbytes::Error::Io(error)),
                ) => failed(error),
                error => failed(error),
            },
        }
    }

    /// The client was dropped, so the event loop has nothing more to do.
    pub(crate) fn is_requests_done(&self) -> bool {
        match self {
            Self::V5(error) => matches!(**error, rumqttc::v5::ConnectionError::RequestsDone),
            Self::V311(error) => matches!(**error, rumqttc::ConnectionError::RequestsDone),
        }
    }

    /// The broker took the session over for another client with the same id (MQTT 5 says so).
    pub(crate) fn is_taken_over(&self) -> bool {
        match self {
            Self::V5(error) => matches!(
                **error,
                rumqttc::v5::ConnectionError::MqttState(
                    rumqttc::v5::StateError::ServerDisconnect {
                        reason_code: v5_packets::DisconnectReasonCode::SessionTakenOver,
                        ..
                    }
                )
            ),
            Self::V311(_) => false,
        }
    }

    /// The connection was simply closed or reset, without a reason.
    pub(crate) fn is_dropped(&self) -> bool {
        use rumqttc::v5::{ConnectionError as V5Error, StateError as V5State};
        use rumqttc::{ConnectionError as V311Error, StateError as V311State};

        match self {
            Self::V5(error) => matches!(
                **error,
                V5Error::Io(_)
                    | V5Error::MqttState(
                        V5State::Io(_)
                            | V5State::ConnectionAborted
                            | V5State::Deserialization(rumqttc::v5::mqttbytes::Error::Io(_))
                    )
            ),
            Self::V311(error) => matches!(
                **error,
                V311Error::Io(_)
                    | V311Error::MqttState(
                        V311State::Io(_)
                            | V311State::ConnectionAborted
                            | V311State::Deserialization(rumqttc::mqttbytes::Error::Io(_))
                    )
            ),
        }
    }
}

impl std::fmt::Display for WireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::V5(error) => error.fmt(f),
            Self::V311(error) => error.fmt(f),
        }
    }
}

/// The size of `message` as an MQTT 5 PUBLISH, counting the packet id QoS 1 and 2 carry. Only
/// MQTT 5 brokers announce a maximum packet size to check it against.
pub(crate) fn publish_size(message: &Outbound) -> usize {
    let mut packet = v5_packets::Publish::new(
        message.topic.clone(),
        message.qos.to_rumqttc(),
        message.payload.clone(),
        Some(message.properties.clone()),
    );
    packet.pkid = 1;
    packet.size()
}

/// The size of an MQTT 5 SUBSCRIBE to `filters`.
pub(crate) fn subscribe_size(filters: &[String], qos: QoS) -> usize {
    let mut packet = v5_packets::Subscribe::new_many(
        filters
            .iter()
            .map(|filter| v5_packets::Filter::new(filter.clone(), qos.to_rumqttc())),
        None,
    );
    packet.pkid = 1;
    packet.size()
}
