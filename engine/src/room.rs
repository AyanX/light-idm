use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

use iroh::EndpointId;
use subtle::ConstantTimeEq;

use crate::{
    Error, FileOffer, INVITE_LIFETIME, RESUME_WINDOW, Refusal, Result,
    codes::Registration,
    invite::{Secret, ShareId},
    random_bytes,
    source::valid_offset,
    wire::{Command, Reply, Request, validate_display_name},
};

const MAX_PENDING: usize = 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseReason {
    Completed,
    Cancelled,
    SourceChanged,
    SourceUnreadable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShareSnapshot {
    pub limit: u8,
    pub invite_open: bool,
    pub invite_remaining_seconds: u64,
    pub can_finish: bool,
    pub pending: Vec<PendingRequest>,
    pub recipients: Vec<RecipientProgress>,
    pub delivered: u8,
    pub closed: Option<CloseReason>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingRequest {
    pub name: String,
    pub code: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecipientStage {
    AwaitingAcceptance,
    Downloading,
    Paused,
    RestartAvailable,
    Saved,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecipientProgress {
    pub request: PendingRequest,
    pub stage: RecipientStage,
    pub verified_bytes: u64,
}

pub(crate) struct Room {
    pub share: ShareId,
    secret: Secret,
    invite_expires: Duration,
    limit: u8,
    offer: FileOffer,
    pending: BTreeMap<EndpointId, PendingRequest>,
    declined: VecDeque<EndpointId>,
    recipients: BTreeMap<EndpointId, Recipient>,
    pub close: Option<CloseReason>,
    pub code_registration: Option<Registration>,
}

struct Recipient {
    request: PendingRequest,
    phase: Phase,
}

#[derive(Clone, Copy)]
struct Checkpoint {
    issued: u64,
    verified: u64,
    retry_until: Option<Duration>,
    receipt: Secret,
    can_report_saved: bool,
}

enum Phase {
    Approved,
    Active(Checkpoint),
    Paused(Checkpoint),
    Saved {
        receipt: Secret,
        confirm_by: Option<Duration>,
    },
    Cancelled,
}

pub(crate) enum Decision {
    Reply(Reply),
    Transfer { code: u32, offset: u64 },
    Saved,
}

impl Room {
    pub fn new(limit: u8, offer: FileOffer, now: Duration) -> Result<Self> {
        if !(1..=5).contains(&limit) {
            return Err(Error::InvalidLimit);
        }
        Ok(Self {
            share: random_bytes()?,
            secret: random_bytes()?,
            invite_expires: now + INVITE_LIFETIME,
            limit,
            offer,
            pending: BTreeMap::new(),
            declined: VecDeque::new(),
            recipients: BTreeMap::new(),
            close: None,
            code_registration: None,
        })
    }

    fn full(&self) -> bool {
        self.recipients.len() >= usize::from(self.limit)
    }

    pub fn file(&self) -> FileOffer {
        self.offer.clone()
    }

    fn invite_open(&self, now: Duration) -> bool {
        self.close.is_none() && now < self.invite_expires && !self.full()
    }

    pub fn invite(&self, now: Duration) -> Result<(ShareId, Secret)> {
        if self.full() {
            return Err(Refusal::Full.into());
        }
        if !self.invite_open(now) {
            return Err(Refusal::InviteUnavailable.into());
        }
        Ok((self.share, self.secret))
    }

    pub fn refresh(&mut self, now: Duration) -> Result<(ShareId, Secret)> {
        if self.full() {
            return Err(Refusal::Full.into());
        }
        self.secret = random_bytes()?;
        self.invite_expires = now + INVITE_LIFETIME;
        self.pending.clear();
        self.declined.clear();
        self.invite(now)
    }

    pub fn approve(&mut self, code: u32, now: Duration) -> Result<()> {
        if self.full() {
            return Err(Refusal::Full.into());
        }
        if !self.invite_open(now) {
            return Err(Refusal::InviteUnavailable.into());
        }
        let (peer, request) = self.take_pending(code)?;
        self.recipients.insert(
            peer,
            Recipient {
                request,
                phase: Phase::Approved,
            },
        );
        if self.full() {
            self.pending.clear();
        }
        Ok(())
    }

    pub fn decline(&mut self, code: u32) -> Result<()> {
        let (peer, _) = self.take_pending(code)?;
        self.remember_decline(peer);
        Ok(())
    }

    fn remember_decline(&mut self, peer: EndpointId) {
        if self.declined.len() == MAX_PENDING {
            self.declined.pop_front();
        }
        self.declined.push_back(peer);
    }

    fn take_pending(&mut self, code: u32) -> Result<(EndpointId, PendingRequest)> {
        let peer = self
            .pending
            .iter()
            .find_map(|(peer, entry)| (entry.code == code).then_some(*peer))
            .ok_or(Error::UnknownRequest)?;
        self.pending
            .remove_entry(&peer)
            .ok_or(Error::UnknownRequest)
    }

    fn matching_code(&self) -> Result<u32> {
        loop {
            let code = u32::from_ne_bytes(random_bytes()?) % 1_000_000;
            if !self.pending.values().any(|entry| entry.code == code)
                && !self
                    .recipients
                    .values()
                    .any(|entry| entry.request.code == code)
            {
                return Ok(code);
            }
        }
    }

    fn join(
        &mut self,
        peer: EndpointId,
        secret: Secret,
        name: String,
        now: Duration,
    ) -> Result<Reply> {
        if self.recipients.contains_key(&peer) {
            return Ok(self.status(peer, now));
        }
        if now >= self.invite_expires || !bool::from(self.secret.ct_eq(&secret)) {
            return Ok(Reply::Refused(Refusal::InviteUnavailable));
        }
        if self.declined.contains(&peer) || self.full() || self.pending.contains_key(&peer) {
            return Ok(self.status(peer, now));
        }
        if validate_display_name(&name).is_err() {
            return Ok(Reply::Refused(Refusal::InvalidName));
        }
        if self.pending.len() >= MAX_PENDING {
            return Ok(Reply::Refused(Refusal::QueueFull));
        }
        let code = self.matching_code()?;
        self.pending.insert(peer, PendingRequest { name, code });
        Ok(Reply::Pending(code))
    }

    fn status(&self, peer: EndpointId, now: Duration) -> Reply {
        if let Some(recipient) = self.recipients.get(&peer) {
            return match recipient.phase {
                Phase::Saved { .. } => Reply::Refused(Refusal::AlreadySaved),
                Phase::Cancelled => Reply::Refused(Refusal::Cancelled),
                _ => Reply::Approved(self.offer.clone()),
            };
        }
        if self.declined.contains(&peer) {
            return Reply::Refused(Refusal::Declined);
        }
        if self.full() {
            return Reply::Refused(Refusal::Full);
        }
        if now >= self.invite_expires {
            return Reply::Refused(Refusal::InviteUnavailable);
        }
        match self.pending.get(&peer) {
            Some(request) => Reply::Pending(request.code),
            None => Reply::Refused(Refusal::ApprovalRequired),
        }
    }

    pub fn decide(
        &mut self,
        peer: EndpointId,
        request: Request,
        now: Duration,
    ) -> Result<Decision> {
        if request.share != self.share {
            return Ok(Decision::Reply(Reply::Refused(Refusal::InviteUnavailable)));
        }
        let answer = match request.command {
            Command::Join { secret, name } => Decision::Reply(self.join(peer, secret, name, now)?),
            Command::Status => Decision::Reply(self.status(peer, now)),
            Command::Start { offset, restart } => match self.start(peer, offset, restart, now) {
                Ok(code) => Decision::Transfer { code, offset },
                Err(error) => return Self::refusal(error),
            },
            Command::Cancel => Decision::Reply(self.cancel(peer)),
            Command::Saved(receipt) => match self.record_saved(peer, receipt, now) {
                Ok(()) => Decision::Saved,
                Err(reason) => Decision::Reply(Reply::Refused(reason)),
            },
        };
        Ok(answer)
    }

    fn refusal(error: Error) -> Result<Decision> {
        match error {
            Error::Refused(reason) => Ok(Decision::Reply(Reply::Refused(reason))),
            _ => Err(error),
        }
    }

    fn cancel(&mut self, peer: EndpointId) -> Reply {
        if let Some(recipient) = self.recipients.get_mut(&peer) {
            if matches!(recipient.phase, Phase::Saved { .. }) {
                return Reply::Refused(Refusal::AlreadySaved);
            }
            recipient.phase = Phase::Cancelled;
            return Reply::Cancelled;
        }
        if self.pending.remove(&peer).is_some() {
            self.remember_decline(peer);
        }
        if self.declined.contains(&peer) {
            return Reply::Cancelled;
        }
        Reply::Refused(Refusal::ApprovalRequired)
    }

    fn start(
        &mut self,
        peer: EndpointId,
        offset: u64,
        restart: bool,
        now: Duration,
    ) -> Result<u32> {
        let recipient = self
            .recipients
            .get_mut(&peer)
            .ok_or(Refusal::ApprovalRequired)?;
        if !valid_offset(self.offer.size, offset) || (restart && offset != 0) {
            return Err(Refusal::InvalidOffset.into());
        }
        let checkpoint = match recipient.phase {
            Phase::Active(_) => return Err(Refusal::Busy.into()),
            Phase::Cancelled => return Err(Refusal::Cancelled.into()),
            Phase::Saved { .. } => return Err(Refusal::AlreadySaved.into()),
            Phase::Paused(checkpoint) if !restart => {
                if checkpoint.retry_until.is_none_or(|until| now >= until) {
                    return Err(Refusal::ResumeExpired.into());
                }
                if offset < checkpoint.verified || offset > checkpoint.issued {
                    return Err(Refusal::InvalidOffset.into());
                }
                Checkpoint {
                    issued: offset,
                    verified: offset,
                    retry_until: checkpoint
                        .retry_until
                        .filter(|_| offset == checkpoint.verified),
                    can_report_saved: false,
                    ..checkpoint
                }
            }
            Phase::Approved | Phase::Paused(_) => {
                if offset != 0 {
                    return Err(Refusal::InvalidOffset.into());
                }
                // A receiver that lost the first reply can repeat Start at zero.
                let retry_until = match recipient.phase {
                    Phase::Paused(checkpoint) if checkpoint.verified == 0 => {
                        checkpoint.retry_until.filter(|&until| now < until)
                    }
                    _ => None,
                };
                Checkpoint {
                    issued: 0,
                    verified: 0,
                    retry_until,
                    receipt: random_bytes()?,
                    can_report_saved: false,
                }
            }
        };
        recipient.phase = Phase::Active(checkpoint);
        Ok(recipient.request.code)
    }

    fn active(&mut self, peer: EndpointId) -> Result<&mut Checkpoint> {
        match self.recipients.get_mut(&peer).map(|entry| &mut entry.phase) {
            Some(Phase::Active(checkpoint)) => Ok(checkpoint),
            _ => Err(Error::Cancelled),
        }
    }

    pub fn issued(&mut self, peer: EndpointId, offset: u64) -> Result<()> {
        let size = self.offer.size;
        let active = self.active(peer)?;
        if offset <= active.issued || !valid_offset(size, offset) {
            return Err(Error::Protocol);
        }
        active.issued = offset;
        Ok(())
    }

    pub fn verified(&mut self, peer: EndpointId, offset: u64) -> Result<()> {
        let size = self.offer.size;
        let active = self.active(peer)?;
        if offset <= active.verified || offset > active.issued || !valid_offset(size, offset) {
            return Err(Error::Protocol);
        }
        active.verified = offset;
        active.retry_until = None;
        Ok(())
    }

    pub fn receipt(&mut self, peer: EndpointId) -> Result<Secret> {
        let size = self.offer.size;
        let checkpoint = self.active(peer)?;
        if checkpoint.verified != size {
            return Err(Error::Protocol);
        }
        checkpoint.can_report_saved = true;
        Ok(checkpoint.receipt)
    }

    pub fn disconnect(&mut self, peer: EndpointId, now: Duration) {
        if let Some(recipient) = self.recipients.get_mut(&peer)
            && let Phase::Active(mut checkpoint) = recipient.phase
        {
            checkpoint.retry_until.get_or_insert(now + RESUME_WINDOW);
            recipient.phase = Phase::Paused(checkpoint);
        }
    }

    fn record_saved(
        &mut self,
        peer: EndpointId,
        receipt: Secret,
        now: Duration,
    ) -> std::result::Result<(), Refusal> {
        let entry = self
            .recipients
            .get_mut(&peer)
            .ok_or(Refusal::ApprovalRequired)?;
        match entry.phase {
            Phase::Saved {
                receipt: original, ..
            } if bool::from(original.ct_eq(&receipt)) => Ok(()),
            Phase::Active(checkpoint) | Phase::Paused(checkpoint)
                if checkpoint.can_report_saved
                    && bool::from(checkpoint.receipt.ct_eq(&receipt)) =>
            {
                entry.phase = Phase::Saved {
                    receipt,
                    confirm_by: Some(now + RESUME_WINDOW),
                };
                Ok(())
            }
            Phase::Cancelled => Err(Refusal::Cancelled),
            _ => Err(Refusal::InvalidReceipt),
        }
    }

    pub fn confirm_saved(&mut self, peer: EndpointId) {
        if let Some(entry) = self.recipients.get_mut(&peer)
            && let Phase::Saved { confirm_by, .. } = &mut entry.phase
        {
            *confirm_by = None;
        }
    }

    pub fn tick(&mut self, now: Duration) {
        if now >= self.invite_expires {
            self.pending.clear();
            self.declined.clear();
        }
        if self.close.is_none() && self.full() && self.transfers_finished(now) {
            self.close = Some(CloseReason::Completed);
        }
    }

    fn transfers_finished(&self, now: Duration) -> bool {
        self.recipients.values().all(|entry| match entry.phase {
            Phase::Cancelled
            | Phase::Saved {
                confirm_by: None, ..
            } => true,
            Phase::Saved {
                confirm_by: Some(deadline),
                ..
            } => now >= deadline,
            _ => false,
        })
    }

    fn can_finish(&self, now: Duration) -> bool {
        self.close.is_none()
            && self.pending.is_empty()
            && self
                .recipients
                .values()
                .any(|entry| matches!(entry.phase, Phase::Saved { .. }))
            && self.transfers_finished(now)
    }

    pub fn finish(&mut self, now: Duration) -> Result<()> {
        if !self.can_finish(now) {
            return Err(Error::ShareNotFinished);
        }
        self.close = Some(CloseReason::Completed);
        Ok(())
    }

    pub fn snapshot(&self, now: Duration) -> ShareSnapshot {
        let delivered = self
            .recipients
            .values()
            .filter(|entry| matches!(entry.phase, Phase::Saved { .. }))
            .count() as u8;
        let (pending, recipients) = if self.close.is_some() {
            (Vec::new(), Vec::new())
        } else {
            let pending = self.pending.values().cloned().collect();
            let recipients = self
                .recipients
                .values()
                .map(|entry| {
                    let (stage, verified_bytes) = match entry.phase {
                        Phase::Approved => (RecipientStage::AwaitingAcceptance, 0),
                        Phase::Active(checkpoint) => {
                            (RecipientStage::Downloading, checkpoint.verified)
                        }
                        Phase::Paused(checkpoint)
                            if checkpoint.retry_until.is_some_and(|until| now < until) =>
                        {
                            (RecipientStage::Paused, checkpoint.verified)
                        }
                        Phase::Paused(_) => (RecipientStage::RestartAvailable, 0),
                        Phase::Saved { .. } => (RecipientStage::Saved, self.offer.size),
                        Phase::Cancelled => (RecipientStage::Cancelled, 0),
                    };
                    RecipientProgress {
                        request: entry.request.clone(),
                        stage,
                        verified_bytes,
                    }
                })
                .collect();
            (pending, recipients)
        };
        ShareSnapshot {
            limit: self.limit,
            invite_open: self.invite_open(now),
            invite_remaining_seconds: self
                .invite_expires
                .saturating_sub(now)
                .as_millis()
                .div_ceil(1000) as u64,
            can_finish: self.can_finish(now),
            pending,
            recipients,
            delivered,
            closed: self.close,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use iroh::SecretKey;

    use super::*;
    use crate::CHUNK_BYTES;

    fn room(limit: u8) -> Room {
        let offer = FileOffer {
            name: "original".to_owned(),
            size: 2 * CHUNK_BYTES as u64 + 3,
            sha256: [0; 32],
        };
        Room::new(limit, offer, Duration::ZERO).unwrap()
    }

    fn request(room: &mut Room, peer: EndpointId) -> u32 {
        match room
            .join(peer, room.secret, "Receiver".to_owned(), Duration::ZERO)
            .unwrap()
        {
            Reply::Pending(code) => code,
            reply => panic!("expected pending, got {reply:?}"),
        }
    }

    #[test]
    fn refresh_and_expiry_do_not_revoke_an_approval() {
        let mut room = room(2);
        let approved = SecretKey::generate().public();
        let pending = SecretKey::generate().public();
        let code = request(&mut room, approved);
        room.approve(code, Duration::ZERO).unwrap();
        let pending_code = request(&mut room, pending);
        assert_eq!(pending_code, request(&mut room, pending));
        let previous = room.secret;
        room.refresh(Duration::from_secs(1)).unwrap();
        assert!(room.pending.is_empty());
        assert!(matches!(
            room.join(
                pending,
                previous,
                "Receiver".to_owned(),
                Duration::from_secs(1)
            )
            .unwrap(),
            Reply::Refused(Refusal::InviteUnavailable)
        ));
        let deadline = INVITE_LIFETIME + Duration::from_secs(1);
        room.tick(deadline);
        assert!(matches!(
            room.join(pending, room.secret, "Receiver".to_owned(), deadline)
                .unwrap(),
            Reply::Refused(Refusal::InviteUnavailable)
        ));
        assert!(matches!(
            room.status(approved, deadline),
            Reply::Approved(_)
        ));
        room.start(approved, 0, true, deadline).unwrap();
    }

    #[test]
    fn resume_validates_the_peer_offset_and_deadline() {
        let mut room = room(1);
        let approved = SecretKey::generate().public();
        let other = SecretKey::generate().public();
        let code = request(&mut room, approved);
        room.approve(code, Duration::ZERO).unwrap();
        room.start(approved, 0, true, Duration::ZERO).unwrap();
        let boundary = CHUNK_BYTES as u64;
        room.issued(approved, boundary).unwrap();
        room.verified(approved, boundary).unwrap();
        room.disconnect(approved, Duration::ZERO);
        assert!(matches!(
            room.start(other, boundary, false, Duration::ZERO),
            Err(Error::Refused(Refusal::ApprovalRequired))
        ));
        for invalid in [boundary - 1, boundary * 2, room.offer.size + 1] {
            assert!(matches!(
                room.start(approved, invalid, false, Duration::ZERO),
                Err(Error::Refused(Refusal::InvalidOffset))
            ));
        }
        let before_expiry = RESUME_WINDOW - Duration::from_millis(1);
        room.start(approved, boundary, false, before_expiry)
            .unwrap();
        room.disconnect(approved, before_expiry);
        assert!(matches!(
            room.start(approved, boundary, false, RESUME_WINDOW),
            Err(Error::Refused(Refusal::ResumeExpired))
        ));
        assert_eq!(
            room.snapshot(RESUME_WINDOW).recipients[0].stage,
            RecipientStage::RestartAvailable
        );
        room.start(approved, 0, true, RESUME_WINDOW).unwrap();
        assert_eq!(room.snapshot(RESUME_WINDOW).recipients.len(), 1);

        room.issued(approved, boundary).unwrap();
        room.disconnect(approved, RESUME_WINDOW);
        let next_deadline = RESUME_WINDOW * 2;
        let before_expiry = next_deadline - Duration::from_millis(1);
        room.start(approved, boundary, false, before_expiry)
            .unwrap();
        let end = room.offer.size;
        room.issued(approved, end).unwrap();
        room.verified(approved, end).unwrap();
        room.disconnect(approved, before_expiry);
        room.start(approved, end, false, next_deadline).unwrap();
        room.disconnect(approved, next_deadline);
        assert!(matches!(
            room.start(approved, end, false, before_expiry + RESUME_WINDOW),
            Err(Error::Refused(Refusal::ResumeExpired))
        ));
    }

    #[test]
    fn a_receipt_needs_the_completed_attempt_and_counts_once() {
        let mut room = room(1);
        let peer = SecretKey::generate().public();
        let code = request(&mut room, peer);
        room.approve(code, Duration::ZERO).unwrap();
        room.start(peer, 0, true, Duration::ZERO).unwrap();
        let token = room.active(peer).unwrap().receipt;
        assert_eq!(
            room.record_saved(peer, token, Duration::ZERO),
            Err(Refusal::InvalidReceipt)
        );
        let size = room.offer.size;
        room.issued(peer, size).unwrap();
        room.verified(peer, size).unwrap();
        assert_eq!(room.receipt(peer).unwrap(), token);
        room.disconnect(peer, Duration::ZERO);
        room.record_saved(peer, token, Duration::ZERO).unwrap();
        room.record_saved(peer, token, Duration::from_secs(1))
            .unwrap();
        room.tick(Duration::from_secs(1));
        assert_eq!(room.snapshot(Duration::ZERO).delivered, 1);
        assert!(room.close.is_none());
        room.confirm_saved(peer);
        room.tick(Duration::from_secs(1));
        assert_eq!(room.close, Some(CloseReason::Completed));
        assert!(room.snapshot(Duration::ZERO).recipients.is_empty());
    }
}
