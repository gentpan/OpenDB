use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, TryLockError};

type TaskFn = Arc<dyn Fn(usize) + Send + Sync + 'static>;

struct AnalyticsJob {
    workers: usize,
    next_worker: AtomicUsize,
    task: TaskFn,
}

struct PoolShared {
    job: Option<Arc<AnalyticsJob>>,
    generation: u64,
    pending: usize,
}

struct PoolInner {
    state: Mutex<PoolShared>,
    cvar: Condvar,
}

struct FinishGuard<'a> {
    inner: &'a PoolInner,
}

impl Drop for FinishGuard<'_> {
    fn drop(&mut self) {
        let mut shared = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if shared.pending > 0 {
            shared.pending -= 1;
        }
        if shared.pending == 0 {
            self.inner.cvar.notify_all();
        }
    }
}

struct AnalyticsPool {
    dispatch_lock: Mutex<()>,
    inner: Arc<PoolInner>,
    extra_workers: usize,
}

fn execute_job(job: &AnalyticsJob) {
    loop {
        let slot = job.next_worker.fetch_add(1, Ordering::Relaxed);
        if slot >= job.workers {
            break;
        }
        (job.task)(slot);
    }
}

impl AnalyticsPool {
    fn new(total_workers: usize) -> Self {
        let workers = total_workers.clamp(2, 16);
        let extra_workers = workers - 1;
        let inner = Arc::new(PoolInner {
            state: Mutex::new(PoolShared {
                job: None,
                generation: 0,
                pending: 0,
            }),
            cvar: Condvar::new(),
        });
        let mut spawned = 0usize;
        for worker_idx in 0..extra_workers {
            let worker_inner = inner.clone();
            let res = std::thread::Builder::new()
                .name(format!("opendb-agg-{worker_idx}"))
                .spawn(move || {
                    let mut seen_gen = 0u64;
                    loop {
                        let job = {
                            let mut shared =
                                worker_inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            while shared.generation == seen_gen {
                                shared = worker_inner
                                    .cvar
                                    .wait(shared)
                                    .unwrap_or_else(|e| e.into_inner());
                            }
                            seen_gen = shared.generation;
                            shared.job.clone()
                        };
                        let _guard = FinishGuard {
                            inner: &worker_inner,
                        };
                        if let Some(job) = job {
                            execute_job(&job);
                        }
                    }
                });
            if res.is_ok() {
                spawned += 1;
            } else {
                break;
            }
        }
        Self {
            dispatch_lock: Mutex::new(()),
            inner,
            extra_workers: spawned,
        }
    }

    fn run(&self, workers: usize, task: TaskFn) {
        if workers <= 1 {
            if workers == 1 {
                task(0);
            }
            return;
        }
        let job = Arc::new(AnalyticsJob {
            workers,
            next_worker: AtomicUsize::new(0),
            task,
        });
        match self.dispatch_lock.try_lock() {
            Ok(_dispatch_guard) => {
                {
                    let mut shared = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    shared.generation = shared.generation.wrapping_add(1);
                    shared.job = Some(job.clone());
                    shared.pending = 1 + self.extra_workers;
                    self.inner.cvar.notify_all();
                }
                {
                    let _guard = FinishGuard { inner: &self.inner };
                    execute_job(&job);
                }
                let mut shared = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                while shared.pending > 0 {
                    shared = self
                        .inner
                        .cvar
                        .wait(shared)
                        .unwrap_or_else(|e| e.into_inner());
                }
                shared.job = None;
            }
            Err(TryLockError::WouldBlock | TryLockError::Poisoned(_)) => {
                execute_job(&job);
            }
        }
    }
}

fn global_analytics_pool() -> Option<&'static AnalyticsPool> {
    static POOL: OnceLock<Option<AnalyticsPool>> = OnceLock::new();
    POOL.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map_or(1, usize::from)
            .min(16);
        (workers >= 2).then(|| AnalyticsPool::new(workers))
    })
    .as_ref()
}

pub(crate) fn run_analytics_workers(workers: usize, task: impl Fn(usize) + Send + Sync + 'static) {
    if workers <= 1 {
        if workers == 1 {
            task(0);
        }
        return;
    }
    if let Some(pool) = global_analytics_pool() {
        pool.run(workers, Arc::new(task));
    } else {
        for w in 0..workers {
            task(w);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn analytics_pool_executes_all_slots_and_handles_nested_fallback() {
        let n = 16usize;
        let seen: Arc<Vec<AtomicUsize>> = Arc::new((0..n).map(|_| AtomicUsize::new(0)).collect());
        let seen_ref = seen.clone();
        run_analytics_workers(n, move |slot| {
            seen_ref[slot].fetch_add(1, Ordering::Relaxed);
            if slot == 0 {
                // Nested call falls back inline without deadlock.
                let nested = Arc::new(AtomicUsize::new(0));
                let nested_ref = nested.clone();
                run_analytics_workers(4, move |_| {
                    nested_ref.fetch_add(1, Ordering::Relaxed);
                });
                assert_eq!(nested.load(Ordering::Relaxed), 4);
            }
        });
        for item in seen.iter() {
            assert_eq!(item.load(Ordering::Relaxed), 1);
        }
    }
}
