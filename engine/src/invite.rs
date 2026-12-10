use std::{net::SocketAddr, str::FromStr};

use iroh::{EndpointAddr, EndpointId, RelayMap, RelayUrl, TransportAddr, defaults};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

const PREFIX: &str = "ft1.";
const MAX_TOKEN_BYTES: usize = 512;
pub(crate) type ShareId = [u8; 16];
pub(crate) type Secret = [u8; 32];

#[derive(Clone)]
pub struct Invite {
    pub(crate) share: ShareId,
    pub(crate) secret: Secret,
    pub(crate) sender_id: EndpointId,
    pub(crate) route: Route,
}

#[derive(Clone)]
pub(crate) enum Route {
    Direct(SocketAddr),
    Relay(RelayUrl),
}

#[derive(Serialize, Deserialize)]
enum InviteRoute {
    Direct(SocketAddr),
    Relay(String),
}

#[derive(Serialize, Deserialize)]
struct InviteToken {
    share: ShareId,
    secret: Secret,
    endpoint: [u8; 32],
    route: InviteRoute,
}

impl Invite {
    /// The URL-fragment value to give to the receiver. Treat it as a secret.
    pub fn encode(&self) -> Result<String> {
        let route = match &self.route {
            Route::Direct(addr) => InviteRoute::Direct(*addr),
            Route::Relay(url) => InviteRoute::Relay(url.to_string()),
        };
        let data = postcard::to_allocvec(&InviteToken {
            share: self.share,
            secret: self.secret,
            endpoint: *self.sender_id.as_bytes(),
            route,
        })
        .map_err(|_| Error::InvalidInvite)?;
        Ok(format!("{PREFIX}{}", hex::encode(data)))
    }

    pub(crate) fn address(&self, relays: &RelayMap) -> EndpointAddr {
        let sender = EndpointAddr::new(self.sender_id);
        match &self.route {
            Route::Direct(addr) => sender.with_ip_addr(*addr),
            Route::Relay(url) => sender.with_relay_url(url.clone()).with_addrs(
                relays
                    .urls::<Vec<_>>()
                    .into_iter()
                    .map(TransportAddr::Relay),
            ),
        }
    }
}

impl FromStr for Invite {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        if text.len() > MAX_TOKEN_BYTES {
            return Err(Error::InvalidInvite);
        }
        let data = text.strip_prefix(PREFIX).ok_or(Error::InvalidInvite)?;
        let data = hex::decode(data).map_err(|_| Error::InvalidInvite)?;
        let (token, tail) =
            postcard::take_from_bytes::<InviteToken>(&data).map_err(|_| Error::InvalidInvite)?;
        if !tail.is_empty() {
            return Err(Error::InvalidInvite);
        }
        let sender_id =
            EndpointId::from_bytes(&token.endpoint).map_err(|_| Error::InvalidInvite)?;
        let route = match token.route {
            InviteRoute::Direct(addr)
                if addr.port() != 0 && !addr.ip().is_unspecified() && !addr.ip().is_multicast() =>
            {
                Route::Direct(addr)
            }
            InviteRoute::Relay(url) => {
                // Compare the full URL with the known origin before creating an endpoint.
                let relays = defaults::prod::default_relay_map();
                let url = relays
                    .urls::<Vec<_>>()
                    .into_iter()
                    .find(|relay| relay.to_string() == url)
                    .ok_or(Error::InvalidInvite)?;
                Route::Relay(url)
            }
            InviteRoute::Direct(_) => return Err(Error::InvalidInvite),
        };
        Ok(Self {
            share: token.share,
            secret: token.secret,
            sender_id,
            route,
        })
    }
}
