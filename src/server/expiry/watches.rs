use super::*;
use crate::Reply;
use std::{collections::HashMap, sync::Weak};
use tokio::sync::oneshot;

#[derive(Default)]
pub(super) struct Waiters(HashMap<Bytes, Vec<(Bytes, oneshot::Sender<Reply>)>>);

impl Waiters {
    pub(super) fn notify(&mut self, core: &Server, target: &[u8]) {
        let Some(bucket) = self.0.get_mut(target) else {
            return;
        };
        for index in (0..bucket.len()).rev() {
            let (own, tx) = &bucket[index];
            if tx.is_closed() || !core.contains_xid(own) {
                bucket.swap_remove(index);
                continue;
            }
            if let Some(reply) = core.observation(own, target) {
                let (_, tx) = bucket.swap_remove(index);
                let _ = tx.send(reply);
            }
        }
        if bucket.is_empty() {
            self.0.remove(target);
        }
    }
}

pub(crate) struct Watch {
    pub(crate) rx: oneshot::Receiver<Reply>,
    slot: Weak<Slot>,
    target: Bytes,
}
impl Drop for Watch {
    fn drop(&mut self) {
        self.rx.close();
        let Some(slot) = self.slot.upgrade() else {
            return;
        };
        let Ok(mut live) = slot.live.lock() else {
            return;
        };
        let Some(room) = live.as_mut() else { return };
        if let Some(bucket) = room.watches.0.get_mut(&self.target) {
            bucket.retain(|(_, tx)| !tx.is_closed());
            if bucket.is_empty() {
                room.watches.0.remove(&self.target);
            }
        }
    }
}

pub(crate) struct Admission {
    pub(crate) crossed: Option<Reply>,
    pub(crate) outcome: Outcome,
    pub(crate) watch: Option<Watch>,
}
impl Rooms {
    pub(crate) fn subscribe(
        &self,
        room: &[u8],
        request: &Request,
        previous: Option<&mut Watch>,
    ) -> io::Result<Admission> {
        self.with_slot(room, self.slot(room)?, |r, slot| {
            // A publication racing this replacement either queued an observation for
            // the old watch or runs after the new admission. No unlocked gap.
            let crossed = previous.and_then(|w| {
                w.rx.close();
                w.rx.try_recv().ok()
            });
            let outcome = r.serve(request, Instant::now(), self.ttl);
            let watch = match &outcome {
                Outcome::Ok(reply) if reply.peer_xid.is_empty() && reply.next_xid.is_empty() => {
                    let target = if request.is_reference() {
                        r.core
                            .cached_peer(&request.self_xid)
                            .expect("admitted reference")
                    } else {
                        &request.peer_xid
                    };
                    let (tx, rx) = oneshot::channel();
                    r.watches
                        .0
                        .entry(target.clone())
                        .or_default()
                        .push((request.self_xid.clone(), tx));
                    Some(Watch {
                        rx,
                        slot: Arc::downgrade(slot),
                        target: target.clone(),
                    })
                }
                _ => None,
            };
            Admission {
                crossed,
                outcome,
                watch,
            }
        })
    }
    pub(crate) fn refresh(&self, room: &[u8], ids: &[Bytes]) -> io::Result<bool> {
        let slot = self
            .registry
            .lock()
            .map_err(|_| poisoned())?
            .get(room)
            .cloned();
        let Some(slot) = slot else { return Ok(false) };
        let mut live = slot.live.lock().map_err(|_| poisoned())?;
        let Some(r) = live.as_mut() else {
            return Ok(false);
        };
        Ok(r.renew(ids, Instant::now(), self.ttl))
    }
    pub(crate) fn ping_interval(&self) -> Duration {
        (self.ttl / 2).clamp(Duration::from_millis(1), Duration::from_secs(600))
    }
}

impl Room {
    fn renew(&mut self, ids: &[Bytes], now: Instant, ttl: Duration) -> bool {
        if !ids.iter().all(|id| {
            self.refreshed
                .get(id)
                .is_some_and(|t| now.duration_since(*t) < ttl)
        }) {
            return false;
        }
        for id in ids {
            self.refreshed.insert(id.clone(), now);
        }
        true
    }
}

#[test]
fn pong_at_first_deadline_cannot_refresh_even_the_younger_row() {
    let ttl = Duration::from_secs(20);
    let start = Instant::now();
    let mut room = Room::default();
    let ids = [vec![1], vec![2]];
    for (i, id) in ids.iter().enumerate() {
        room.serve(
            &Request {
                self_xid: id.clone(),
                ..Request::default()
            },
            start + Duration::from_secs(i as u64),
            ttl,
        );
    }
    assert!(!room.renew(&ids, start + ttl, ttl));
    room.expire(start + ttl + Duration::from_secs(1), ttl, usize::MAX);
    assert!(room.core.is_empty());
    assert!(!room.renew(&ids, start + ttl + Duration::from_secs(1), ttl));
}
