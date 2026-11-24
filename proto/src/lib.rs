// Because Prost is too lose with Rustdoc comments
#![allow(clippy::doc_lazy_continuation)]

/*!
gRPC transport layer for the Hardy BPA.

This crate provides client and server implementations that allow BPA
components (CLAs, services, applications, and routing agents) to
communicate with a BPA instance over gRPC. It uses a session-oriented
bidirectional streaming RPC pattern built around `proxy::RpcProxy`,
which splits each session into independent reader and writer tasks with
message-ID correlation for request/response pairs. Stream closure drives
unregistration, ensuring automatic cleanup on disconnect or crash.

# Modules

- [`client`] -- `RemoteBpa` and per-component client sinks that connect
  to a remote BPA server.
- [`server`] -- gRPC server that exposes a local BPA to remote components,
  with configurable service endpoints.
*/

use hardy_async::sync::spin::Mutex;
use hardy_bpa::async_trait;
use hardy_bpv7::eid;
use std::sync::{Arc, Weak};
use tonic::transport::{self, Channel, Endpoint};
use tracing::{debug, error, info, warn};

pub(crate) mod proto;
pub(crate) mod proxy;

/// Cap (in bytes) on a single encoded gRPC message in either direction.
///
/// Both client and server tonic stubs are configured with this value via
/// `max_encoding_message_size` and `max_decoding_message_size`. Sinks
/// pre-check payload size against [`MAX_PAYLOAD_SIZE`] before sending so
/// an oversized message returns a typed error instead of breaking the
/// stream (which would cascade into `on_close` and unregister the
/// application).
pub const MAX_MESSAGE_SIZE: usize = 16 * 1024 * 1024;

/// Cap (in bytes) on the payload byte slice a sink will accept. Slightly
/// smaller than [`MAX_MESSAGE_SIZE`] to leave headroom for the protobuf
/// message framing (destination string, options, etc.) so a payload that
/// fits the check also fits the encoded message.
pub const MAX_PAYLOAD_SIZE: usize = MAX_MESSAGE_SIZE - 64 * 1024;

/// HTTP/2 initial flow-control window, in bytes, of each stream on the BPA's
/// gRPC connections, advertised by both the server and the clients: twice
/// [`MAX_MESSAGE_SIZE`].
///
/// A registration is one long-lived bidirectional stream, so every bundle a
/// CLA or service exchanges with the BPA crosses one stream, and the sender
/// stops whenever it has a window's worth of bytes unacknowledged. hyper's
/// defaults (1 MiB per stream on the server, 2 MiB on the client) are far
/// smaller than an 8 MiB bundle, so each message stalled on several round
/// trips of `WINDOW_UPDATE`s. A window of two of the largest messages lets one
/// be received and handed on while the next is already in flight.
///
/// The window is also the most data a peer may send on a stream that the
/// receiver has not yet consumed, so it bounds the memory one slow consumer
/// can make the connection buffer.
pub const STREAM_WINDOW_SIZE: u32 = 2 * MAX_MESSAGE_SIZE as u32;

/// HTTP/2 initial flow-control window, in bytes, of a whole gRPC connection,
/// advertised by both the server and the clients: four times
/// [`MAX_MESSAGE_SIZE`], two streams' windows.
///
/// Every stream's data also counts against the connection's window. A client
/// opens a connection per registration, so one stream carries nearly all of
/// it; twice the stream window means the connection's window never runs out
/// before that stream's does, and leaves another stream on the connection
/// (the server's health service, say) its full window alongside. Like the
/// stream window, it bounds the data a peer may send that the receiver has
/// not consumed: 64 MiB per connection, in each direction.
pub const CONNECTION_WINDOW_SIZE: u32 = 4 * MAX_MESSAGE_SIZE as u32;

/// HTTP/2 maximum frame payload, in bytes, the BPA's gRPC endpoints accept:
/// 1 MiB, against the protocol's default of 16 KiB.
///
/// It does not change throughput, but a large message then arrives in 64
/// times fewer frames, each a fixed cost to parse and dispatch, which cut the
/// standalone CLA's CPU by about 30% under bundle load.
pub const MAX_FRAME_SIZE: u32 = 1024 * 1024;

// HTTP/2's limits (RFC 9113 §6.5.2): windows up to 2^31-1, frames from 2^14
// to 2^24-1. The windows follow MAX_MESSAGE_SIZE, so a larger message size
// that took them past the limit, or past u32, fails to compile.
const _: () = {
    assert!(4 * MAX_MESSAGE_SIZE < 1 << 31);
    assert!(MAX_FRAME_SIZE >= 1 << 14 && MAX_FRAME_SIZE < 1 << 24);
};

/// Connects a gRPC channel to `addr` with the BPA's HTTP/2 settings
/// ([`STREAM_WINDOW_SIZE`], [`CONNECTION_WINDOW_SIZE`], [`MAX_FRAME_SIZE`]).
/// Errors as the generated clients' `connect` does.
pub(crate) async fn connect_channel(addr: String) -> Result<Channel, transport::Error> {
    Endpoint::new(addr)?
        .initial_stream_window_size(STREAM_WINDOW_SIZE)
        .initial_connection_window_size(CONNECTION_WINDOW_SIZE)
        .max_frame_size(MAX_FRAME_SIZE)
        .connect()
        .await
}

/// Client-side gRPC stubs that present a remote BPA as a local `BpaRegistration`.
pub mod client;
/// Server-side gRPC endpoints that expose a local BPA to remote components.
pub mod server;

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use tokio::{
        io::AsyncReadExt,
        net::{TcpListener, TcpStream},
    };

    use super::*;

    // The HTTP/2 client connection preface (RFC 9113 §3.4).
    const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    const FRAME_SETTINGS: u8 = 0x4;
    const FRAME_WINDOW_UPDATE: u8 = 0x8;
    const FLAG_ACK: u8 = 0x1;
    const SETTINGS_INITIAL_WINDOW_SIZE: u16 = 0x4;
    const SETTINGS_MAX_FRAME_SIZE: u16 = 0x5;
    // Every connection starts with this window (RFC 9113 §6.9.2).
    const DEFAULT_CONNECTION_WINDOW: u32 = 65_535;

    // What one end of a connection advertises in its first frames: the
    // SETTINGS it sends and the window it gives the whole connection.
    #[derive(Debug, PartialEq)]
    struct Advertised {
        initial_window_size: Option<u32>,
        max_frame_size: Option<u32>,
        connection_window: u32,
    }

    async fn read_frame(stream: &mut TcpStream) -> (u8, u8, u32, Vec<u8>) {
        let mut head = [0u8; 9];
        stream.read_exact(&mut head).await.unwrap();
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
        let stream_id = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7FFF_FFFF;
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload).await.unwrap();
        (head[3], head[4], stream_id, payload)
    }

    // Reads frames until the peer's first SETTINGS and the connection
    // WINDOW_UPDATE that follows it (hyper sends it straight after the
    // SETTINGS when its connection window exceeds the default), skipping
    // SETTINGS acknowledgements.
    async fn read_advertised(stream: &mut TcpStream) -> Advertised {
        let mut settings = None;
        loop {
            let (kind, flags, stream_id, payload) = read_frame(stream).await;
            match kind {
                FRAME_SETTINGS if flags & FLAG_ACK == 0 => {
                    let mut advertised = Advertised {
                        initial_window_size: None,
                        max_frame_size: None,
                        connection_window: DEFAULT_CONNECTION_WINDOW,
                    };
                    for setting in payload.as_chunks::<6>().0 {
                        let value = u32::from_be_bytes(setting[2..].try_into().unwrap());
                        match u16::from_be_bytes([setting[0], setting[1]]) {
                            SETTINGS_INITIAL_WINDOW_SIZE => {
                                advertised.initial_window_size = Some(value)
                            }
                            SETTINGS_MAX_FRAME_SIZE => advertised.max_frame_size = Some(value),
                            _ => {}
                        }
                    }
                    settings = Some(advertised);
                }
                FRAME_WINDOW_UPDATE if stream_id == 0 => {
                    let mut advertised = settings.expect("WINDOW_UPDATE before SETTINGS");
                    advertised.connection_window +=
                        u32::from_be_bytes(payload[..4].try_into().unwrap()) & 0x7FFF_FFFF;
                    return advertised;
                }
                _ => {}
            }
        }
    }

    fn expected() -> Advertised {
        Advertised {
            initial_window_size: Some(STREAM_WINDOW_SIZE),
            max_frame_size: Some(MAX_FRAME_SIZE),
            connection_window: CONNECTION_WINDOW_SIZE,
        }
    }

    // A client channel advertises the windows and frame size in its first
    // frames, as a listener standing in for the BPA reads them.
    #[tokio::test]
    async fn a_client_channel_advertises_the_bpa_settings() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let client = tokio::spawn(connect_channel(addr));

        let (mut stream, _) = listener.accept().await.unwrap();
        let mut preface = [0u8; PREFACE.len()];
        stream.read_exact(&mut preface).await.unwrap();
        assert_eq!(preface, PREFACE);
        assert_eq!(read_advertised(&mut stream).await, expected());
        client.abort();
    }
}
