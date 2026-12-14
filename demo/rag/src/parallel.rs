//! Running many requests a few at a time.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use futures::StreamExt;

/// Runs `task` on every item, `workers` at a time, and hands each result to
/// `done`, in the order they finish, on this task: `done` may change state
/// without a lock.
///
/// After the first error (of a task or of `done`) no new task starts; those
/// already running finish and are handed to `done` as well, so the state
/// keeps what they did (a document they added, say). Returns that first error.
pub async fn for_each<Item, Output, Task, Fut>(
    items: Vec<Item>,
    workers: usize,
    task: Task,
    mut done: impl FnMut(Output) -> Result<()>,
) -> Result<()>
where
    Task: Fn(Item) -> Fut,
    Fut: Future<Output = Result<Output>>,
{
    let stopped = Arc::new(AtomicBool::new(false));
    let runs = futures::stream::iter(items).map(|item| unless_stopped(stopped.clone(), task(item)));
    let mut results = runs.buffer_unordered(workers.max(1));
    let mut first_error = None;
    while let Some(result) = results.next().await {
        let Some(result) = result else {
            continue; // skipped after an error
        };
        if let Err(error) = result.and_then(&mut done) {
            stopped.store(true, Ordering::Relaxed);
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

/// Runs `run` unless `stopped`; futures do nothing until polled, so a
/// skipped one never sends its request.
async fn unless_stopped<Output>(
    stopped: Arc<AtomicBool>,
    run: impl Future<Output = Result<Output>>,
) -> Option<Result<Output>> {
    if stopped.load(Ordering::Relaxed) {
        return None;
    }
    Some(run.await)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    #[tokio::test]
    async fn every_item_is_run_and_handed_over() {
        let mut sum = 0;
        let items: Vec<usize> = (0..100).collect();
        let result = for_each(
            items,
            8,
            |item| async move { Ok(item) },
            |item| {
                sum += item;
                Ok(())
            },
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(sum, 4950);
    }

    #[tokio::test]
    async fn no_task_starts_after_an_error() {
        let ran = Arc::new(AtomicUsize::new(0));
        let items: Vec<usize> = (0..1000).collect();
        let task = |item: usize| {
            let ran = ran.clone();
            async move {
                ran.fetch_add(1, Ordering::Relaxed);
                if item == 3 {
                    Err(anyhow::anyhow!("boom"))
                } else {
                    Ok(item)
                }
            }
        };
        let result = for_each(items, 1, task, |_| Ok(())).await;
        assert_eq!(result.unwrap_err().to_string(), "boom");
        assert_eq!(ran.load(Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn an_error_of_done_stops_the_work_too() {
        let mut handed = 0;
        let items: Vec<usize> = (0..1000).collect();
        let result = for_each(
            items,
            1,
            |item| async move { Ok(item) },
            |_| {
                handed += 1;
                if handed == 2 {
                    Err(anyhow::anyhow!("disk full"))
                } else {
                    Ok(())
                }
            },
        )
        .await;
        assert!(result.is_err());
        assert_eq!(handed, 2);
    }
}
