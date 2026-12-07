use std::time::Duration;

use chrono::{TimeDelta, Utc};
use ractor::Actor;
use tempfile::tempdir;
use tokio::time::{Instant, timeout};
use uuid::Uuid;

use super::{StoreActor, StoreChanges, StoreMsg};
use crate::daemon::actors::call;
use crate::domain::{API_VERSION, ActiveTurn, ThreadId};
use crate::message::schedule::ScheduleMessageRequest;
use crate::message::{MessageId, MessageSendRequest, MessageSourceSelector, MessageTarget};
use crate::thread_ref::Caller;

/// How soon a commit must reach a waiting loop
const PROMPT: Duration = Duration::from_millis(50);

/// Longer than the wait that must not end
const QUIET: Duration = Duration::from_millis(300);

fn reminder() -> ScheduleMessageRequest {
    let message_id = MessageId::new();
    let thread = ThreadId(Uuid::now_v7());
    ScheduleMessageRequest {
        api_version: API_VERSION,
        deliver_at: Utc::now() + TimeDelta::hours(1),
        request: MessageSendRequest {
            api_version: API_VERSION,
            message_id,
            target: MessageTarget::Caller {
                caller: Caller {
                    t3_thread: Some("abc123".into()),
                    session: Some(thread),
                },
            },
            source: MessageSourceSelector::Thread { thread },
            body: "check".into(),
            reply_to: None,
            conversation_id: message_id.as_uuid(),
            active_turn: ActiveTurn::Queue,
        },
    }
}

#[tokio::test]
async fn a_commit_wakes_every_subscriber_at_once_and_a_read_wakes_none() {
    let dir = tempdir().unwrap();
    let (store, handle) = Actor::spawn(None, StoreActor, dir.path().join("db").into())
        .await
        .unwrap();
    let first = StoreChanges::subscribe(&store).await;
    let second = StoreChanges::subscribe(&store).await;
    // the first wait returns at once, so a loop reads its work at start
    timeout(PROMPT, first.changed_or(None)).await.unwrap();
    timeout(PROMPT, second.changed_or(None)).await.unwrap();

    let due = call(&store, |reply| StoreMsg::NextScheduledMessageDue { reply })
        .await
        .unwrap();
    assert_eq!(due, None);
    assert!(timeout(QUIET, first.changed_or(None)).await.is_err());

    let started = Instant::now();
    call(&store, |reply| StoreMsg::ScheduleMessage {
        request: reminder(),
        now: Utc::now(),
        reply,
    })
    .await
    .unwrap();
    timeout(PROMPT, first.changed_or(None)).await.unwrap();
    timeout(PROMPT, second.changed_or(None)).await.unwrap();
    assert!(started.elapsed() < PROMPT * 2, "{:?}", started.elapsed());

    // a deadline ends a wait with no commit
    let started = Instant::now();
    first
        .changed_or(Some(Instant::now() + Duration::from_millis(20)))
        .await;
    assert!(started.elapsed() < PROMPT, "{:?}", started.elapsed());

    store.stop(None);
    handle.await.unwrap();
}

#[tokio::test]
async fn another_connections_commit_wakes_subscribers() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("db");
    let (store, handle) = Actor::spawn(None, StoreActor, path.clone().into())
        .await
        .unwrap();
    let changes = StoreChanges::subscribe(&store).await;
    timeout(PROMPT, changes.changed_or(None)).await.unwrap();
    // a worker process writes through its own connection
    let worker = rusqlite::Connection::open(&path).unwrap();
    let insert = |id: &str| {
        worker
            .execute(
                "INSERT INTO pruned_outputs (kind, id, pruned_at, bytes, reason)
                 VALUES ('task', ?1, 'x', 0, 'age')",
                [id],
            )
            .unwrap();
    };

    // the actor's periodic check finds it with no message sent
    insert("a");
    timeout(Duration::from_millis(1500), changes.changed_or(None))
        .await
        .unwrap();

    // a message the daemon sends after the commit finds it at once, as a task
    // watch's read does after its worker exits
    insert("b");
    let started = Instant::now();
    call(&store, |reply| StoreMsg::NextScheduledMessageDue { reply })
        .await
        .unwrap();
    timeout(PROMPT, changes.changed_or(None)).await.unwrap();
    assert!(started.elapsed() < PROMPT * 2, "{:?}", started.elapsed());

    // with nothing committed since, no tick wakes it
    assert!(
        timeout(Duration::from_millis(2500), changes.changed_or(None))
            .await
            .is_err()
    );

    store.stop(None);
    handle.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn store_actor_runs_on_hb_store_thread_without_blocking_tokio_runtime() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("db");
    let (store, handle) = Actor::spawn(None, StoreActor, path.clone().into())
        .await
        .unwrap();

    let worker_name = match store
        .call(
            |reply| StoreMsg::WorkerThreadName { reply },
            Some(Duration::from_secs(1)),
        )
        .await
        .unwrap()
    {
        ractor::rpc::CallResult::Success(name) => name,
        other => panic!("unexpected call result: {other:?}"),
    };
    assert_eq!(worker_name.as_deref(), Some("hb-store"));

    // hold a SQLite write lock from an external connection so a write StoreMsg
    // blocks inside rusqlite's busy_timeout on hb-store
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();

    let store_clone = store.clone();
    let write_task = tokio::spawn(async move {
        call(&store_clone, |reply| StoreMsg::ScheduleMessage {
            request: reminder(),
            now: Utc::now(),
            reply,
        })
        .await
    });

    // on a current_thread Tokio runtime, this sleep and spawned task can only
    // make progress if StoreActor is NOT blocking the Tokio thread
    let started = Instant::now();
    tokio::time::sleep(Duration::from_millis(40)).await;
    let ping = tokio::spawn(async { 42_u32 }).await.unwrap();
    assert_eq!(ping, 42);
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "Tokio runtime stalled while SQLite waited on lock: {:?}",
        started.elapsed()
    );
    assert!(
        !write_task.is_finished(),
        "write must still be waiting on external SQLite write lock"
    );

    // releasing the write lock lets hb-store commit immediately
    writer.execute_batch("COMMIT").unwrap();
    let saved = timeout(Duration::from_secs(2), write_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(saved.request.body, "check");

    // PRAGMA optimize also runs cleanly through the actor
    call(&store, |reply| StoreMsg::Optimize { reply })
        .await
        .unwrap();

    store.stop(None);
    handle.await.unwrap();
}
