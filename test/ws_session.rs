use rendezqueue::{Reply, Request, WsError, WsSession, WsUpdate};

fn idle() -> (WsSession, Request) {
    let mut s = WsSession::new(b"local".to_vec());
    let open = s.start().unwrap().send.pop().unwrap();
    let bound = s
        .receive(Reply {
            self_xid: open.self_xid,
            peer_xid: b"other".to_vec(),
            ..Reply::default()
        })
        .unwrap()
        .send
        .pop()
        .unwrap();
    assert_eq!(bound.peer_xid, b"other");
    (s, bound)
}

fn push(r: &Request) -> Reply {
    Reply {
        self_xid: r.self_xid.clone(),
        next_xid: b"other1".to_vec(),
        values: vec![vec![], vec![255, 0]],
        ..Reply::default()
    }
}

#[test]
fn crossed_push_advances_once_and_keeps_the_entire_local_full_for_replay() {
    let (mut s, bound) = idle();
    let data = s.enqueue(b"out".to_vec()).unwrap().send.pop().unwrap();
    assert_eq!(data.values, [b"out".to_vec()]);
    let crossed = push(&bound);
    let event = s.receive(crossed.clone()).unwrap();
    assert_eq!(event.delivery, Some(crossed.values.clone()));
    assert_eq!(event.send.len(), 1);
    assert_eq!(event.send[0].self_xid, data.next_xid);
    assert_eq!(s.generation(), 1);
    assert_eq!(s.receive(crossed.clone()).unwrap(), WsUpdate::default());
    s.disconnect();
    assert_eq!(s.receive(crossed), Err(WsError::NotConnected));
    assert_eq!(s.start().unwrap().send, [data, event.send[0].clone()]);
}

#[test]
fn cut_before_observation_replays_frozen_full_before_tail() {
    let (mut s, bound) = idle();
    let data = s.enqueue(b"out".to_vec()).unwrap().send;
    s.disconnect();
    assert_eq!(s.enqueue(b"tail".to_vec()).unwrap(), WsUpdate::default());
    assert_eq!(s.start().unwrap().send, data);
    let event = s.receive(push(&bound)).unwrap();
    assert_eq!(event.delivery, Some(push(&bound).values));
    assert_eq!(event.send[0].values, [b"tail".to_vec()]);
}

#[test]
fn idle_completion_pipelines_sealed_empty_before_current_and_ignores_late_frames() {
    let (mut s, bound) = idle();
    let event = s.receive(push(&bound)).unwrap();
    let [sealed, current] = event.send.as_slice() else {
        panic!("expected two publications");
    };
    assert_eq!(sealed.self_xid, bound.self_xid);
    assert!(!sealed.next_xid.is_empty());
    assert!(sealed.values.is_empty());
    assert_eq!(sealed.peer_xid, bound.peer_xid);
    assert_eq!(current.self_xid, sealed.next_xid);
    for reply in [
        push(&bound),
        Reply {
            self_xid: bound.self_xid,
            ..Reply::default()
        },
        Reply {
            self_xid: current.self_xid.clone(),
            ..Reply::default()
        },
    ] {
        assert_eq!(s.receive(reply).unwrap(), WsUpdate::default());
    }
    s.enqueue(vec![1]).unwrap();
    let empty = Reply {
        values: vec![],
        ..push(current)
    };
    assert_eq!(s.receive(empty).unwrap().delivery, Some(vec![]));
}
