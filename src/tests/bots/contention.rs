use super::*;
use futures_util::{StreamExt, stream};

const WORKERS: usize = 32;
const BOT: u64 = 10_000;

async fn batch<T>(label: &str, count: usize, run: impl AsyncFn(usize) -> T) -> Vec<T> {
    let start = Instant::now();
    let mut samples = stream::iter(0..count)
        .map(|i| {
            let run = &run;
            async move {
                let at = Instant::now();
                let value = run(i).await;
                (at.elapsed(), value)
            }
        })
        .buffer_unordered(WORKERS)
        .collect::<Vec<_>>()
        .await;
    let elapsed = start.elapsed();
    samples.sort_unstable_by_key(|s| s.0);
    eprintln!(
        "{label} n={count} elapsed={elapsed:?} p50={:?} p95={:?} p99={:?} max={:?}",
        samples[count / 2].0,
        samples[count * 95 / 100].0,
        samples[count * 99 / 100].0,
        samples[count - 1].0
    );
    samples.into_iter().map(|s| s.1).collect()
}

pub(super) async fn exercise(store: &Store) {
    let load = std::env::var("EW_BOT_LOAD").as_deref() == Ok("1");
    let count = if load { 8192 } else { 128 };
    let polls = if load { 320 } else { 32 };
    let body = "🦀".repeat(1024);
    for shared in [false, true] {
        let label = if shared { "one bot" } else { "32 bots" };
        let mut ids = batch(label, count, async |i| {
            let bot = if shared {
                BOT
            } else {
                BOT + 1 + (i % WORKERS) as u64
            };
            let request = incoming(BOT + 100 + i as u64, bot, &body, u8::from(shared));
            let Outcome::Accepted(msg) = store.dispatch(request).await.unwrap() else {
                panic!("expected message")
            };
            msg.message_id
        })
        .await;
        if !shared {
            continue;
        }
        ids.sort_unstable();
        assert!(ids.windows(2).all(|p| p[0] < p[1]));
        for (label, offset) in [("read", 0), ("repeat offset", ids[1])] {
            batch(label, polls, async |_| {
                let page = updates(store, BOT, offset, 100).await;
                let start = usize::from(offset != 0);
                assert!(
                    page.iter()
                        .map(|e| e.cursor)
                        .eq(ids[start..start + 100].iter().copied())
                );
                assert!(
                    page.iter()
                        .all(|e| e.message.as_ref().unwrap().text == body)
                );
            })
            .await;
        }
        let sent = batch("same reply", WORKERS, async |_| {
            store
                .bot(reply(BOT, BOT + 100, "answer", 1))
                .await
                .unwrap()
                .sent
                .unwrap()
        })
        .await;
        assert!(sent.iter().all(|msg| msg == &sent[0]));
        batch("competing offsets", WORKERS, async |i| {
            let offset = ids[count - 1 - i];
            let page = updates(store, BOT, offset, 100).await;
            assert!(page[0].cursor >= offset);
            assert_eq!(page.last().unwrap().cursor, ids[count - 1]);
        })
        .await;
        let remaining = updates(store, BOT, 0, 100).await;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].cursor, ids[count - 1]);
    }
}
