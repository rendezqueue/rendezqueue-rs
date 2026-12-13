use crate::{Bytes, Reply, Request};

/// Per-connection correlation state. Clearing this must not clear the retained client.
#[derive(Default)]
pub(crate) struct Channel {
    pub(crate) watching: Option<Request>,
    crossed: Option<Reply>,
}

pub(crate) enum Frame {
    Ignore,
    Unexpected,
    PreviousReceipt,
    CurrentReceipt(Option<Reply>),
    Observe(Reply),
}

impl Channel {
    /// On an ordered, nonduplicating connection the bare frame alone receipts the sole
    /// outstanding request. A push crossing that send belongs to the *admitted* watch;
    /// only consume it once the new FULL for the same self has also been admitted.
    pub(crate) fn receive(
        &mut self,
        active: Option<&Request>,
        current_id: &Bytes,
        reply: Reply,
    ) -> Frame {
        if !reply.is_valid() {
            return Frame::Unexpected;
        }
        if reply.peer_xid.is_empty() && reply.next_xid.is_empty() {
            let Some(request) = active else {
                return Frame::Unexpected;
            };
            if reply.self_xid != request.self_xid {
                return Frame::Unexpected;
            }
            if reply.self_xid != *current_id {
                self.watching = None;
                self.crossed = None;
                return Frame::PreviousReceipt;
            }
            self.watching = Some(request.clone());
            return Frame::CurrentReceipt(self.crossed.take());
        }
        if let Some(watch) = &self.watching {
            if reply.self_xid == watch.self_xid {
                if active.is_some() {
                    self.crossed = Some(reply);
                } else {
                    return Frame::Observe(reply);
                }
            }
        }
        Frame::Ignore
    }
}
