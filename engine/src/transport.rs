use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};

use iroh::{
    Endpoint, RelayMode, SecretKey, Watcher,
    endpoint::{Connection, ConnectionError, QuicTransportConfig, presets},
};

use crate::{
    CloseReason, Error, Result,
    invite::Route,
    random_bytes,
    wire::{ALPN, CONTROL_TIMEOUT},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Network {
    #[default]
    PublicRelays,
    /// Direct iroh over UDP using an explicit address. Intended for host and LAN tests.
    Direct,
}

/// Lets a platform report connectivity changes while an operation owns its endpoint.
pub struct NetworkChange(pub(crate) Endpoint);

impl NetworkChange {
    pub async fn notify(&self) {
        self.0.network_change().await;
    }
}

impl Network {
    pub(crate) fn relay_mode(self) -> RelayMode {
        match self {
            Self::PublicRelays => RelayMode::Default,
            Self::Direct => RelayMode::Disabled,
        }
    }
}

pub(crate) async fn bind(network: Network, sender: bool) -> Result<Endpoint> {
    builder(sender)?
        .relay_mode(network.relay_mode())
        .bind()
        .await
        .map_err(|_| Error::Network)
}

pub(crate) fn builder(sender: bool) -> Result<iroh::endpoint::Builder> {
    let mut builder = Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(&random_bytes()?))
        .transport_config(
            QuicTransportConfig::builder()
                .max_concurrent_bidi_streams(u32::from(sender).into())
                .max_concurrent_uni_streams(u32::from(!sender).into())
                .build(),
        );
    if sender {
        builder = builder.alpns(vec![ALPN.to_vec()]);
    }
    Ok(builder)
}

pub(crate) async fn route(endpoint: &Endpoint, network: Network) -> Result<Route> {
    if endpoint.is_closed() {
        return Err(Error::Closed);
    }
    match network {
        Network::PublicRelays => {
            tokio::select! {
                _ = endpoint.closed() => return Err(Error::Closed),
                ready = tokio::time::timeout(CONTROL_TIMEOUT, endpoint.online()) => {
                    ready.map_err(|_| Error::NoRoute)?;
                }
            }
            endpoint
                .home_relay_status()
                .get()
                .into_iter()
                .find(|relay| relay.is_connected())
                .map(|relay| Route::Relay(relay.url().clone()))
                .ok_or(Error::NoRoute)
        }
        Network::Direct => {
            let addr = endpoint.addr();
            let direct = default_ipv4_socket(endpoint)
                .or_else(|| addr.ip_addrs().copied().find(|addr| addr.is_ipv4()))
                .or_else(|| addr.ip_addrs().copied().next())
                .or_else(|| endpoint.bound_sockets().into_iter().next().map(loopback));
            direct.map(Route::Direct).ok_or(Error::NoRoute)
        }
    }
}

fn default_ipv4_socket(endpoint: &Endpoint) -> Option<SocketAddr> {
    let probe = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    // Connecting this UDP socket lets the kernel choose the source IP without sending data.
    probe.connect((Ipv4Addr::new(192, 0, 2, 1), 9)).ok()?;
    let ip = probe.local_addr().ok()?.ip();
    endpoint
        .bound_sockets()
        .into_iter()
        .find(|addr| addr.is_ipv4() && (addr.ip().is_unspecified() || addr.ip() == ip))
        .map(|addr| SocketAddr::new(ip, addr.port()))
}

fn loopback(mut addr: SocketAddr) -> SocketAddr {
    if addr.ip().is_unspecified() {
        addr.set_ip(if addr.is_ipv4() {
            Ipv4Addr::LOCALHOST.into()
        } else {
            Ipv6Addr::LOCALHOST.into()
        });
    }
    addr
}

const COMPLETE: u32 = 10;
const CANCELLED: u32 = 11;
const SOURCE_CHANGED: u32 = 12;
const SOURCE_UNREADABLE: u32 = 13;
const RECIPIENT_CANCELLED: u32 = 14;
const RECEIPT_CONFIRMED: u32 = 15;

pub(crate) fn close(connection: &Connection, reason: CloseReason) {
    let code = match reason {
        CloseReason::Completed => COMPLETE,
        CloseReason::Cancelled => CANCELLED,
        CloseReason::SourceChanged => SOURCE_CHANGED,
        CloseReason::SourceUnreadable => SOURCE_UNREADABLE,
    };
    connection.close(code.into(), b"");
}

pub(crate) fn cancel_recipient(connection: &Connection) {
    connection.close(RECIPIENT_CANCELLED.into(), b"");
}

pub(crate) fn confirm_receipt(connection: &Connection) {
    connection.close(RECEIPT_CONFIRMED.into(), b"");
}

pub(crate) async fn wait_for_receipt_confirmation(connection: &Connection) -> Result<()> {
    match tokio::time::timeout(CONTROL_TIMEOUT, connection.closed()).await {
        Ok(ConnectionError::ApplicationClosed(close))
            if close.error_code.into_inner() == u64::from(RECEIPT_CONFIRMED) =>
        {
            Ok(())
        }
        _ => Err(Error::Network),
    }
}

pub(crate) fn connection_error(connection: &Connection, error: Error) -> Error {
    if !matches!(error, Error::Network) {
        return error;
    }
    match connection.close_reason() {
        Some(ConnectionError::ApplicationClosed(close)) => match close.error_code.into_inner() {
            n if n == u64::from(COMPLETE) => Error::Closed,
            n if n == u64::from(CANCELLED) || n == u64::from(RECIPIENT_CANCELLED) => {
                Error::Cancelled
            }
            n if n == u64::from(SOURCE_CHANGED) => Error::SourceChanged,
            n if n == u64::from(SOURCE_UNREADABLE) => Error::SourceUnreadable,
            _ => error,
        },
        _ => error,
    }
}

pub(crate) struct Link(pub Connection);

impl Drop for Link {
    fn drop(&mut self) {
        self.0.close(0u32.into(), b"");
    }
}
