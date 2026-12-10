use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use iroh::{
    Endpoint, EndpointAddr, EndpointId, SecretKey, TransportAddr, defaults, endpoint::Incoming,
};
use serde::{Deserialize, Serialize};
use tokio::{task::JoinSet, time};

use crate::{
    Error, INVITE_LIFETIME, Invite, Network, Refusal, Result, now, random_bytes, transport, wire,
};

const ALPN: &[u8] = b"atransfer/join-code/1";
const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const TIMEOUT: Duration = Duration::from_secs(4);
const REVOKE_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_CONNECTIONS: usize = 64;
const MAX_CODES: usize = 4096;
const REQUESTS_PER_SECOND: u16 = 128;

#[derive(Serialize, Deserialize)]
enum Request {
    Register(String),
    Resolve(String),
    Remove(String),
}

#[derive(Serialize, Deserialize)]
enum Reply {
    Registered(String),
    Invite(String),
    Removed,
    Unavailable,
    Busy,
}

#[derive(Clone)]
pub(crate) struct Registration {
    pub directory: EndpointId,
    pub code: String,
}

pub(crate) async fn register(
    endpoint: &Endpoint,
    directory: EndpointId,
    invite: String,
) -> Result<String> {
    match exchange(endpoint, directory, Request::Register(invite), TIMEOUT).await? {
        Reply::Registered(code) => normalize(&code).ok_or(Error::DirectoryUnavailable),
        _ => Err(Error::DirectoryUnavailable),
    }
}

pub(crate) async fn resolve(
    endpoint: &Endpoint,
    directory: EndpointId,
    code: &str,
) -> Result<Invite> {
    let code = normalize(code).ok_or(Error::InvalidInvite)?;
    match exchange(endpoint, directory, Request::Resolve(code), TIMEOUT).await? {
        Reply::Invite(invite) => invite.parse(),
        Reply::Unavailable => Err(Refusal::InviteUnavailable.into()),
        _ => Err(Error::DirectoryUnavailable),
    }
}

pub(crate) async fn remove(endpoint: &Endpoint, registration: Registration) {
    let _ = exchange(
        endpoint,
        registration.directory,
        Request::Remove(registration.code),
        REVOKE_TIMEOUT,
    )
    .await;
}

async fn exchange(
    endpoint: &Endpoint,
    directory: EndpointId,
    request: Request,
    timeout: Duration,
) -> Result<Reply> {
    let relays = defaults::prod::default_relay_map();
    let address = EndpointAddr::new(directory).with_addrs(
        relays
            .urls::<Vec<_>>()
            .into_iter()
            .map(TransportAddr::Relay),
    );
    time::timeout(timeout, async {
        let connection = endpoint
            .connect(address, ALPN)
            .await
            .map_err(|_| Error::Network)?;
        let (mut send, mut recv) = connection.open_bi().await.map_err(|_| Error::Network)?;
        wire::write_frame(&mut send, &request).await?;
        wire::finish(&mut send)?;
        let reply = wire::read_frame(&mut recv, timeout).await?;
        connection.close(0u32.into(), b"");
        Ok::<_, Error>(reply)
    })
    .await
    .map_err(|_| Error::DirectoryUnavailable)?
    .map_err(|_| Error::DirectoryUnavailable)
}

fn normalize(code: &str) -> Option<String> {
    let code = code.trim();
    let normalized = match code.as_bytes() {
        [a, b, c, d, b'-', e, f, g, h] => [*a, *b, *c, *d, *e, *f, *g, *h],
        bytes => bytes.try_into().ok()?,
    };
    let upper = normalized.map(|byte| byte.to_ascii_uppercase());
    upper
        .iter()
        .all(|byte| ALPHABET.contains(byte))
        .then(|| upper.into_iter().map(char::from).collect())
}

/// An in-memory directory for live invites, reachable at a known iroh endpoint ID.
pub struct CodeDirectory(Endpoint);

impl CodeDirectory {
    pub async fn bind(key: [u8; 32]) -> Result<Self> {
        let endpoint = transport::builder(true)?
            .secret_key(SecretKey::from_bytes(&key))
            .alpns(vec![ALPN.to_vec()])
            .relay_mode(Network::PublicRelays.relay_mode())
            .bind()
            .await
            .map_err(|_| Error::Network)?;
        transport::route(&endpoint, Network::PublicRelays).await?;
        Ok(Self(endpoint))
    }

    pub fn id(&self) -> EndpointId {
        self.0.id()
    }

    pub async fn run(self) {
        let records = Arc::new(Mutex::new(Directory::default()));
        let mut connections = JoinSet::new();
        let mut expiry = time::interval(Duration::from_secs(1));
        expiry.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = expiry.tick() => records.lock().expect("code directory lock").expire(now()),
                incoming = self.0.accept() => match incoming {
                    Some(incoming) if connections.len() < MAX_CONNECTIONS => {
                        connections.spawn(serve(incoming, records.clone()));
                    }
                    Some(incoming) => incoming.refuse(),
                    None => break,
                },
                _ = connections.join_next(), if !connections.is_empty() => {},
            }
        }
    }
}

async fn serve(incoming: Incoming, records: Arc<Mutex<Directory>>) {
    let _ = time::timeout(TIMEOUT, async {
        let connection = incoming.await.map_err(|_| Error::Network)?;
        let (mut send, mut recv) = connection.accept_bi().await.map_err(|_| Error::Network)?;
        let request = wire::read_frame(&mut recv, TIMEOUT).await?;
        let reply = records.lock().expect("code directory lock").handle(
            connection.remote_id(),
            request,
            now(),
        );
        wire::write_frame(&mut send, &reply).await?;
        wire::finish(&mut send)?;
        connection.closed().await;
        Ok::<_, Error>(())
    })
    .await;
}

#[derive(Default)]
struct Directory {
    codes: HashMap<String, Entry>,
    owners: HashMap<EndpointId, String>,
    second: u64,
    requests: u16,
}

struct Entry {
    invite: String,
    deadline: Duration,
}

impl Directory {
    fn expire(&mut self, instant: Duration) {
        self.codes.retain(|_, entry| entry.deadline > instant);
        self.owners.retain(|_, code| self.codes.contains_key(code));
    }

    fn handle(&mut self, peer: EndpointId, request: Request, instant: Duration) -> Reply {
        if let Request::Remove(code) = &request {
            if self.owners.get(&peer) == Some(code) {
                self.owners.remove(&peer);
                self.codes.remove(code);
            }
            return Reply::Removed;
        }
        if self.second != instant.as_secs() {
            self.second = instant.as_secs();
            self.requests = 0;
        }
        if self.requests == REQUESTS_PER_SECOND {
            return Reply::Busy;
        }
        self.requests += 1;
        match request {
            Request::Resolve(code) => self
                .codes
                .get(&code)
                .filter(|entry| entry.deadline > instant)
                .map(|entry| Reply::Invite(entry.invite.clone()))
                .unwrap_or(Reply::Unavailable),
            Request::Register(invite) => self.register(peer, invite, instant),
            Request::Remove(_) => unreachable!(),
        }
    }

    fn register(&mut self, owner: EndpointId, invite: String, instant: Duration) -> Reply {
        let Ok(parsed) = invite.parse::<Invite>() else {
            return Reply::Unavailable;
        };
        if parsed.sender_id != owner || !matches!(parsed.route, crate::invite::Route::Relay(_)) {
            return Reply::Unavailable;
        }
        let previous = self.owners.get(&owner);
        if let Some(code) = previous {
            let entry = &self.codes[code];
            if entry.invite == invite && entry.deadline > instant {
                return Reply::Registered(code.clone());
            }
        } else if self.codes.len() >= MAX_CODES {
            return Reply::Busy;
        }
        for _ in 0..4 {
            let Ok(bytes) = random_bytes::<8>() else {
                return Reply::Busy;
            };
            let code: String = bytes
                .into_iter()
                .map(|byte| char::from(ALPHABET[usize::from(byte & 31)]))
                .collect();
            if self.codes.contains_key(&code) {
                continue;
            }
            if let Some(old) = self.owners.insert(owner, code.clone()) {
                self.codes.remove(&old);
            }
            self.codes.insert(
                code.clone(),
                Entry {
                    invite,
                    deadline: instant + INVITE_LIFETIME,
                },
            );
            return Reply::Registered(code);
        }
        Reply::Busy
    }
}
