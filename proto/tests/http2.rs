//! HTTP/2 settings of the BPA's gRPC server (H2-02).
//!
//! The server advertises the BPA's flow-control windows and frame size in
//! its first frames, as a raw HTTP/2 client reads them off the wire. The
//! client channel's twin (H2-01) is a unit test in `src/lib.rs`: it needs
//! the crate-internal `connect_channel`.

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
};

use hardy_async::TaskPool;
use hardy_bpa::bpa::Bpa;
use hardy_bpv7::eid::{IpnNodeId, NodeId};
use hardy_proto::{
    CONNECTION_WINDOW_SIZE, MAX_FRAME_SIZE, STREAM_WINDOW_SIZE,
    server::{Config, GrpcServer},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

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
// WINDOW_UPDATE that follows it (hyper sends it straight after the SETTINGS
// when its connection window exceeds the default), skipping SETTINGS
// acknowledgements.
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

// The BPA's gRPC server advertises the windows and frame size in its first
// frames, as a raw HTTP/2 client reads them.
#[tokio::test]
async fn the_server_advertises_the_bpa_settings() {
    let node_ids = [NodeId::Ipn(IpnNodeId {
        allocator_id: 0,
        node_number: 1,
    })]
    .as_slice()
    .try_into()
    .unwrap();
    let bpa = Arc::new(Bpa::builder().node_ids(node_ids).build().await.unwrap());
    let server = GrpcServer::new(
        &Config {
            address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            services: vec!["cla".into()],
        },
        bpa.clone(),
    )
    .unwrap();
    let addr = server.local_addr();
    let tasks = TaskPool::new();
    let cancel = tasks.cancel_token().clone();
    hardy_async::spawn!(tasks, "test_grpc_server", async move {
        server.serve(cancel).await.unwrap();
    });

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(PREFACE).await.unwrap();
    // An empty SETTINGS frame: the client's half of the preface.
    stream
        .write_all(&[0, 0, 0, FRAME_SETTINGS, 0, 0, 0, 0, 0])
        .await
        .unwrap();
    assert_eq!(
        read_advertised(&mut stream).await,
        Advertised {
            initial_window_size: Some(STREAM_WINDOW_SIZE),
            max_frame_size: Some(MAX_FRAME_SIZE),
            connection_window: CONNECTION_WINDOW_SIZE,
        }
    );

    drop(stream);
    tasks.shutdown().await;
    bpa.shutdown().await;
}
