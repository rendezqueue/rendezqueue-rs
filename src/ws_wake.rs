use crate::{Bytes, Record, Reply};

/// An observation reads the peer row; it never republishes the watcher's request.
pub(crate) fn bound_observation(own: &Bytes, row: &Record) -> Option<Reply> {
    if row.peer_xid != *own || row.next_xid.is_empty() {
        None
    } else {
        Some(Reply {
            self_xid: own.clone(),
            peer_xid: Vec::new(),
            next_xid: row.next_xid.clone(),
            values: row.values.clone(),
        })
    }
}
