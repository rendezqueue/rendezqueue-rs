use rendezqueue::{Reply, Request, WsError, WsSession, WsUpdate};

fn receipt(r: &Request) -> Reply {
    Reply {
        self_xid: r.self_xid.clone(),
        ..Reply::default()
    }
}

fn idle() -> (WsSession, Request) {
    let mut s = WsSession::new(b"local".to_vec());
    let open = s.start().unwrap().send.unwrap();
    assert_eq!(s.receive(receipt(&open)).unwrap(), WsUpdate::default());
    let bound = s
        .receive(Reply {
            peer_xid: b"other".to_vec(),
            ..receipt(&open)
        })
        .unwrap()
        .send
        .unwrap();
    assert_eq!(bound.peer_xid, b"other");
    assert_eq!(s.receive(receipt(&bound)).unwrap(), WsUpdate::default());
    (s, bound)
}

fn push(r: &Request) -> Reply {
    Reply {
        next_xid: b"other1".to_vec(),
        values: vec![vec![], vec![255, 0]],
        ..receipt(r)
    }
}

#[test]
fn crossed_push_waits_for_receipt_of_new_full_then_delivers_once() {
    let (mut s, bound) = idle();
    let data = s.enqueue(b"out".to_vec()).unwrap().send.unwrap();
    assert_eq!(data.values, [b"out".to_vec()]);
    let crossed = push(&bound);
    assert_eq!(s.receive(crossed.clone()).unwrap(), WsUpdate::default());
    assert!(s.awaiting_receipt());
    assert_eq!(s.generation(), 0);
    let event = s.receive(receipt(&data)).unwrap();
    assert_eq!(event.delivery, Some(crossed.values.clone()));
    let current = event.send.unwrap();
    assert_eq!(current.self_xid, data.next_xid);
    assert_eq!(s.generation(), 1);
    assert_eq!(s.receive(receipt(&current)).unwrap(), WsUpdate::default());
    assert_eq!(s.receive(crossed).unwrap(), WsUpdate::default());
    s.disconnect();
    assert_eq!(s.start().unwrap().send, Some(data.clone()));
    assert_eq!(s.receive(receipt(&data)).unwrap().send, Some(current));
}

#[test]
fn cut_discards_crossed_frame_but_replays_frozen_full_before_tail() {
    let (mut s, bound) = idle();
    let data = s.enqueue(b"out".to_vec()).unwrap().send.unwrap();
    let crossed = push(&bound);
    assert_eq!(s.receive(crossed.clone()).unwrap(), WsUpdate::default());
    s.disconnect();
    assert_eq!(s.enqueue(b"tail".to_vec()).unwrap(), WsUpdate::default());
    assert_eq!(s.start().unwrap().send, Some(data.clone()));
    assert_eq!(s.receive(receipt(&data)).unwrap(), WsUpdate::default());
    assert_eq!(s.generation(), 0);
    let event = s.receive(crossed.clone()).unwrap();
    assert_eq!(event.delivery, Some(crossed.values));
    assert_eq!(event.send.unwrap().values, [b"tail".to_vec()]);
}

#[test]
fn idle_completion_publishes_sealed_empty_previous_before_current() {
    let (mut s, bound) = idle();
    let event = s
        .receive(Reply {
            values: vec![],
            ..push(&bound)
        })
        .unwrap();
    assert_eq!(event.delivery, Some(vec![]));
    let sealed = event.send.unwrap();
    assert_eq!(sealed.self_xid, bound.self_xid);
    assert!(!sealed.next_xid.is_empty());
    assert!(sealed.values.is_empty());
    assert_eq!(sealed.peer_xid, bound.peer_xid);
    let current = s.receive(receipt(&sealed)).unwrap().send.unwrap();
    assert_eq!(current.self_xid, sealed.next_xid);
    assert_eq!(s.receive(push(&bound)).unwrap(), WsUpdate::default());
    assert!(s.awaiting_receipt());
    assert_eq!(s.receive(receipt(&sealed)), Err(WsError::UnexpectedFrame));
}
