use pretty_assertions::assert_eq;
use tempfile::TempDir;

use prometheus_client::metrics::counter::Counter;

use super::*;
use crate::status::StopReason;
use crate::supervise::Stops;

/// A fake `/proc` with processes `(pid, pgid, smaps_rollup Pss in kB or none, statm resident
/// pages)`.
fn fake_proc(processes: &[(i32, i32, Option<u64>, u64)]) -> TempDir {
    let dir = TempDir::new().unwrap();
    for (pid, pgid, pss, resident) in processes {
        let process = dir.path().join(pid.to_string());
        std::fs::create_dir_all(&process).unwrap();
        // The command holds a space and a parenthesis, as commands may.
        std::fs::write(
            process.join("stat"),
            format!("{pid} (python3 -m x)) S 1 {pgid} {pgid} 0 -1 4194304 0 0"),
        )
        .unwrap();
        if let Some(kib) = pss {
            std::fs::write(
                process.join("smaps_rollup"),
                format!("00400000-7ffd [rollup]\nRss:    9999 kB\nPss:    {kib} kB\n"),
            )
            .unwrap();
        }
        std::fs::write(process.join("statm"), format!("100 {resident} 10 1 0 50 0")).unwrap();
    }
    std::fs::create_dir_all(dir.path().join("self")).unwrap();
    std::fs::write(dir.path().join("sys"), "not a process").unwrap();
    dir
}

#[test]
fn a_groups_memory_is_the_pss_of_its_processes_else_their_rss() {
    let proc = fake_proc(&[
        (100, 100, Some(1000), 1),
        (101, 100, None, 3),
        (200, 200, Some(5000), 1),
    ]);
    let page = page_size();
    assert_eq!(
        group_memory(proc.path(), 100, NoPss::UseRss),
        Some(1000 * 1024 + 3 * page)
    );
    assert_eq!(
        group_memory(proc.path(), 200, NoPss::UseRss),
        Some(5000 * 1024)
    );
    assert_eq!(group_memory(proc.path(), 300, NoPss::UseRss), Some(0));
    assert_eq!(
        group_memory(&proc.path().join("missing"), 100, NoPss::UseRss),
        Some(0)
    );
}

#[test]
fn a_forked_groups_memory_is_unknown_without_every_pss() {
    // A forked process's RSS counts the fork server's shared pages: it never stands in.
    let proc = fake_proc(&[
        (100, 100, Some(1000), 1),
        (101, 100, None, 3),
        (200, 200, Some(5000), 1),
    ]);
    assert_eq!(group_memory(proc.path(), 100, NoPss::Unknown), None);
    assert_eq!(
        group_memory(proc.path(), 200, NoPss::Unknown),
        Some(5000 * 1024)
    );
    assert_eq!(group_memory(proc.path(), 300, NoPss::Unknown), Some(0));
}

#[test]
fn a_zombie_in_a_forked_group_counts_as_nothing() {
    // B54: an unreaped child has no PSS to read, and no memory either; the sample stands.
    let proc = fake_proc(&[(100, 100, Some(1000), 1), (101, 100, None, 3)]);
    zombie(proc.path(), 101, &[]);
    assert_eq!(
        group_memory(proc.path(), 100, NoPss::Unknown),
        Some(1000 * 1024)
    );
    assert_eq!(
        group_memory(proc.path(), 100, NoPss::UseRss),
        Some(1000 * 1024)
    );
}

#[test]
fn a_process_whose_main_thread_ended_while_others_run_is_counted() {
    // Codex's reviews of B54: its other threads still hold its memory, read through one of
    // them (as on Linux, the ended main thread's own files have none).
    let proc = fake_proc(&[(100, 100, Some(1000), 1), (101, 100, None, 0)]);
    zombie(proc.path(), 101, &[(102, 2000, 5)]);
    assert_eq!(
        group_memory(proc.path(), 100, NoPss::Unknown),
        Some(3000 * 1024)
    );
    assert_eq!(
        group_memory(proc.path(), 100, NoPss::UseRss),
        Some(3000 * 1024)
    );
}

#[test]
fn a_process_whose_threads_cant_be_listed_is_read_through_its_own_files() {
    // B357: its main thread ended and its `task` folder gone as it ends (a race on a real
    // `/proc`): read as it is, its own files standing.
    let proc = fake_proc(&[(100, 100, Some(1000), 1), (101, 100, None, 3)]);
    std::fs::write(
        proc.path().join("101/stat"),
        "101 (python3 -m x)) Z 100 100 100 0 -1 4194372 0 0",
    )
    .unwrap();
    let page = page_size();
    assert_eq!(
        group_memory(proc.path(), 100, NoPss::UseRss),
        Some(1000 * 1024 + 3 * page)
    );
    assert_eq!(group_memory(proc.path(), 100, NoPss::Unknown), None);
}

/// Makes process `pid` in a fake `/proc` a zombie: its state, and its main thread's, `Z`;
/// `running` its other threads, still running: `(tid, Pss in kB, statm resident pages)`.
fn zombie(proc: &Path, pid: i32, running: &[(i32, u64, u64)]) {
    let process = proc.join(pid.to_string());
    let stat = |state: &str| format!("{pid} (python3 -m x)) {state} 100 100 100 0 -1 4194372 0 0");
    std::fs::write(process.join("stat"), stat("Z")).unwrap();
    let main = process.join("task").join(pid.to_string());
    std::fs::create_dir_all(&main).unwrap();
    std::fs::write(main.join("stat"), stat("Z")).unwrap();
    for (tid, kib, resident) in running {
        let thread = process.join("task").join(tid.to_string());
        std::fs::create_dir_all(&thread).unwrap();
        std::fs::write(thread.join("stat"), stat("S")).unwrap();
        std::fs::write(
            thread.join("smaps_rollup"),
            format!("00400000-7ffd [rollup]\nRss:    9999 kB\nPss:    {kib} kB\n"),
        )
        .unwrap();
        std::fs::write(thread.join("statm"), format!("100 {resident} 10 1 0 50 0")).unwrap();
    }
}

#[test]
fn the_process_group_is_read_after_the_command() {
    assert_eq!(process_group("42 (a b) c)) S 1 40 40 0"), Some(40));
    assert_eq!(process_group("42 (sh) S 1 7 7"), Some(7));
    assert_eq!(process_group("42 (sh"), None);
    assert_eq!(process_group("42 (sh) S 1"), None);
}

#[test]
fn the_limit_is_the_smallest_memory_max_up_to_the_root() {
    let proc = TempDir::new().unwrap();
    std::fs::create_dir_all(proc.path().join("self")).unwrap();
    std::fs::write(proc.path().join("self/cgroup"), "0::/kubepods/pod1/c1\n").unwrap();
    let cgroup = TempDir::new().unwrap();
    let c1 = cgroup.path().join("kubepods/pod1/c1");
    std::fs::create_dir_all(&c1).unwrap();
    std::fs::write(c1.join("memory.max"), "max\n").unwrap();
    std::fs::write(
        cgroup.path().join("kubepods/pod1/memory.max"),
        "2147483648\n",
    )
    .unwrap();
    std::fs::write(cgroup.path().join("kubepods/memory.max"), "8589934592\n").unwrap();
    assert_eq!(
        cgroup_limit(proc.path(), cgroup.path()).unwrap(),
        Some(2 << 30)
    );

    // In a pod with its own cgroup namespace, the path is `/`.
    std::fs::write(proc.path().join("self/cgroup"), "0::/\n").unwrap();
    std::fs::write(cgroup.path().join("memory.max"), "1073741824\n").unwrap();
    assert_eq!(
        cgroup_limit(proc.path(), cgroup.path()).unwrap(),
        Some(1 << 30)
    );
}

#[test]
fn without_a_limit_or_cgroup_v2_there_is_none() {
    let proc = TempDir::new().unwrap();
    std::fs::create_dir_all(proc.path().join("self")).unwrap();
    let cgroup = TempDir::new().unwrap();
    std::fs::write(proc.path().join("self/cgroup"), "0::/user.slice\n").unwrap();
    std::fs::create_dir_all(cgroup.path().join("user.slice")).unwrap();
    std::fs::write(cgroup.path().join("user.slice/memory.max"), "max\n").unwrap();
    assert_eq!(cgroup_limit(proc.path(), cgroup.path()).unwrap(), None);
    // cgroup v1 only.
    std::fs::write(proc.path().join("self/cgroup"), "4:memory:/user.slice\n").unwrap();
    assert_eq!(cgroup_limit(proc.path(), cgroup.path()).unwrap(), None);
    std::fs::remove_file(proc.path().join("self/cgroup")).unwrap();
    assert!(cgroup_limit(proc.path(), cgroup.path()).is_err());
}

#[test]
fn the_budget_is_configured_or_the_limit_less_a_tenth_by_slot() {
    assert_eq!(
        budget(Some(512 << 20), Some(8 << 30), 2, WORKER_RESERVE),
        Some(512 << 20)
    );
    assert_eq!(budget(None, Some(1000), 2, WORKER_RESERVE), Some(450));
    assert_eq!(budget(None, Some(1000), 0, WORKER_RESERVE), Some(900));
    assert_eq!(budget(None, None, 2, WORKER_RESERVE), None);
    // Standalone keeps a quarter; a reserve can be a size; it never goes below zero.
    assert_eq!(budget(None, Some(4000), 2, STANDALONE_RESERVE), Some(1500));
    assert_eq!(
        budget(None, Some(4000), 2, Reserve::Bytes(1000)),
        Some(1500)
    );
    assert_eq!(budget(None, Some(4000), 2, Reserve::Bytes(9000)), Some(0));
}

#[test]
fn sizes_are_shown_as_people_read_them() {
    assert_eq!(show_size(512), "512 B");
    assert_eq!(show_size(64 << 10), "64 KiB");
    assert_eq!(show_size(1536 << 20), "1.5 GiB");
    assert_eq!(show_size(100 << 20), "100 MiB");
    assert_eq!(show_size(u64::MAX), "16777216 TiB");
    assert_eq!(
        over_budget_message(2 << 30, 2_469_606_195),
        "exceeded memory budget 2 GiB (2.3 GiB used)"
    );
}

#[test]
fn the_default_watch_measures_from_proc_every_second() {
    assert_eq!(
        MemoryWatch::default(),
        MemoryWatch {
            budget: None,
            ceiling: None,
            task_exec: None,
            interval: Duration::from_secs(1),
            proc_root: PathBuf::from("/proc"),
        }
    );
}

#[tokio::test]
async fn over_budget_records_the_peak_and_completes_past_the_budget() {
    let proc = fake_proc(&[(100, 100, Some(1000), 0)]);
    let watch = MemoryWatch {
        budget: Some(2000 * 1024),
        ceiling: None,
        task_exec: None,
        interval: Duration::from_millis(10),
        proc_root: proc.path().to_path_buf(),
    };
    let seen = SharedSeen::default();
    let grow = {
        let rollup = proc.path().join("100/smaps_rollup");
        async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            std::fs::write(rollup, "Pss: 3000 kB\n").unwrap();
            std::future::pending::<()>().await;
        }
    };
    let used = tokio::select! {
        used = over_budget(&watch, 100, &seen, NoPss::UseRss) => used,
        () = grow => unreachable!(),
    };
    assert_eq!(used, 3000 * 1024);
    assert_eq!(
        *seen.lock().unwrap(),
        MemorySeen {
            peak: 3000 * 1024,
            last: 3000 * 1024,
            over: Some(3000 * 1024)
        }
    );
}

#[tokio::test]
async fn without_a_budget_it_only_measures() {
    let proc = fake_proc(&[(100, 100, Some(1000), 0)]);
    let watch = MemoryWatch {
        interval: Duration::from_millis(10),
        proc_root: proc.path().to_path_buf(),
        ..MemoryWatch::default()
    };
    let seen = SharedSeen::default();
    let waited = tokio::time::timeout(
        Duration::from_millis(100),
        over_budget(&watch, 100, &seen, NoPss::UseRss),
    )
    .await;
    assert!(waited.is_err());
    assert_eq!(seen.lock().unwrap().peak, 1000 * 1024);
    assert_eq!(seen.lock().unwrap().over, None);
}

#[tokio::test]
async fn a_group_watch_reports_its_kill_and_stops_when_dropped() {
    // A group ID no kernel hands out (above any pid_max): the kill finds nothing.
    let pgid = i32::MAX;
    let proc = fake_proc(&[(pgid, pgid, Some(3000), 0)]);
    let watch = MemoryWatch {
        budget: Some(2000 * 1024),
        ceiling: None,
        task_exec: None,
        interval: Duration::from_millis(10),
        proc_root: proc.path().to_path_buf(),
    };
    let seen = SharedSeen::default();
    let (killed_tx, mut killed) = Stops::new();
    let kills = Counter::default();
    let _watching = watch_group(
        watch.clone(),
        pgid,
        seen.clone(),
        killed_tx,
        kills.clone(),
        NoPss::UseRss,
    );
    let reason = tokio::time::timeout(Duration::from_secs(5), killed.next_reason())
        .await
        .unwrap();
    assert_eq!(reason, StopReason::OomKilled);
    assert_eq!(seen.lock().unwrap().over, Some(3000 * 1024));
    // Told before the kill, which is counted right after it.
    for _ in 0..100 {
        if kills.get() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(kills.get(), 1);

    let (quiet_tx, mut quiet) = Stops::new();
    let watching = watch_group(
        MemoryWatch {
            budget: None,
            ceiling: None,
            task_exec: None,
            ..watch
        },
        pgid,
        SharedSeen::default(),
        quiet_tx,
        Counter::default(),
        NoPss::UseRss,
    );
    drop(watching);
    // Dropped: the task is aborted, nothing is ever sent.
    let nothing = tokio::time::timeout(Duration::from_millis(50), quiet.next_reason()).await;
    assert!(nothing.is_err());
}

#[tokio::test]
async fn a_forked_group_over_the_budget_by_rss_alone_isnt_killed() {
    // PSS unreadable, RSS (shared with the fork server) far over the budget: no kill on it.
    let pgid = i32::MAX;
    let proc = fake_proc(&[(pgid, pgid, None, 1_000_000)]);
    let watch = MemoryWatch {
        budget: Some(1024),
        ceiling: None,
        task_exec: None,
        interval: Duration::from_millis(5),
        proc_root: proc.path().to_path_buf(),
    };
    let (stop_tx, mut stop) = Stops::new();
    let kills = Counter::default();
    let seen = SharedSeen::default();
    let _forked = watch_group(
        watch.clone(),
        pgid,
        seen.clone(),
        stop_tx,
        kills.clone(),
        NoPss::Unknown,
    );
    let nothing = tokio::time::timeout(Duration::from_millis(100), stop.next_reason()).await;
    assert!(nothing.is_err());
    assert_eq!((kills.get(), seen.lock().unwrap().peak), (0, 0));
    // The same group spawned: RSS stands in, and it is killed.
    let (stop_tx, mut stop) = Stops::new();
    let _spawned = watch_group(
        watch,
        pgid,
        SharedSeen::default(),
        stop_tx,
        kills,
        NoPss::UseRss,
    );
    let reason = tokio::time::timeout(Duration::from_secs(5), stop.next_reason())
        .await
        .unwrap();
    assert_eq!(reason, StopReason::OomKilled);
}

#[test]
fn a_task_asking_for_its_own_budget_is_watched_with_it_the_ceiling_is_the_limit_less_its_reserve() {
    let watch = MemoryWatch {
        budget: Some(100),
        ceiling: None,
        task_exec: None,
        ..MemoryWatch::default()
    };
    assert_eq!(watch.for_task(Some(500)).budget, Some(500));
    assert_eq!(watch.for_task(None).budget, Some(100));
    let ceiled = MemoryWatch {
        ceiling: Some(300),
        ..watch
    };
    assert_eq!(
        ceiled.for_task(Some(500)).budget,
        Some(300),
        "a moved cleanup's"
    );
    assert_eq!(ceiling(1000, Reserve::Percent(10)), 900);
    assert_eq!(ceiling(1000, Reserve::Bytes(2000)), 0);
}

#[test]
fn a_nodes_usage_is_its_resident_memory_cpu_and_its_containers_memory_and_limit() {
    // Decision 463.
    let proc = TempDir::new().unwrap();
    std::fs::create_dir_all(proc.path().join("self")).unwrap();
    // utime 250, stime 50 ticks (fields 14 and 15), the command holding a space and a ')'.
    let mut stat = "42 (schedr) x) S".to_owned();
    for n in 4..=52 {
        stat.push(' ');
        stat.push_str(match n {
            14 => "250",
            15 => "50",
            _ => "0",
        });
    }
    std::fs::write(proc.path().join("self/stat"), stat).unwrap();
    std::fs::write(proc.path().join("self/statm"), "1000 300 10 1 0 50 0\n").unwrap();
    std::fs::write(proc.path().join("self/cgroup"), "0::/pod/c1\n").unwrap();
    let cgroup = TempDir::new().unwrap();
    let c1 = cgroup.path().join("pod/c1");
    std::fs::create_dir_all(&c1).unwrap();
    std::fs::write(c1.join("memory.current"), "52428800\n").unwrap();
    std::fs::write(cgroup.path().join("pod/memory.max"), "1073741824\n").unwrap();
    let usage = crate::memory::node_usage(proc.path(), cgroup.path(), 4096, 100).unwrap();
    assert_eq!(
        usage,
        schedr_model::usage::NodeUsage {
            resident_bytes: 300 * 4096,
            cpu_seconds: 3.0,
            container_bytes: Some(50 << 20),
            container_limit_bytes: Some(1 << 30),
        }
    );
    // Outside a cgroup v2: the process's own only.
    std::fs::write(proc.path().join("self/cgroup"), "4:memory:/x\n").unwrap();
    let usage = crate::memory::node_usage(proc.path(), cgroup.path(), 4096, 100).unwrap();
    assert_eq!(
        (usage.container_bytes, usage.container_limit_bytes),
        (None, None)
    );
    // No /proc: nothing.
    let empty = TempDir::new().unwrap();
    assert_eq!(
        crate::memory::node_usage(empty.path(), cgroup.path(), 4096, 100),
        None
    );
}

#[test]
fn running_tasks_are_reported_largest_first_with_their_latest_sample_until_dropped() {
    // Decision 463: what the heartbeat names.
    let memory = crate::memory::RunningMemory::default();
    let named = |attempt: &str, task: &str| schedr_model::usage::TaskMemory {
        attempt_id: attempt.to_owned(),
        dag_id: "sync".to_owned(),
        run_id: "r1".to_owned(),
        task_id: task.to_owned(),
        map_index: None,
        bytes: 0,
    };
    let (small, large) = (SharedSeen::default(), SharedSeen::default());
    let first = memory.watch(named("a1", "extract"), small.clone());
    let second = memory.watch(named("a2", "load"), large.clone());
    small.lock().unwrap().last = 10;
    {
        let mut seen = large.lock().unwrap();
        seen.peak = 900;
        seen.last = 500;
    }
    assert_eq!(
        memory
            .now()
            .iter()
            .map(|t| (t.task_id.as_str(), t.bytes))
            .collect::<Vec<_>>(),
        [("load", 500), ("extract", 10)],
        "the latest sample, not the peak"
    );
    drop(second);
    assert_eq!(memory.now().len(), 1);
    drop(first);
    assert_eq!(memory.now(), []);
}

#[test]
fn a_fork_servers_measure_with_a_pss_unread_is_no_measure() {
    // Grok's review of M5.1h: a shim without its PSS left the server's own uncounted and
    // published 0; now the last measure stays.
    let proc = fake_proc(&[
        (100, 100, Some(8000), 10),
        (101, 100, None, 10),
        (200, 200, Some(1000), 10),
    ]);
    assert_eq!(
        crate::fork::servers_memory(proc.path(), &[200]),
        Some(1000 * 1024)
    );
    assert_eq!(crate::fork::servers_memory(proc.path(), &[100, 200]), None);
    assert_eq!(
        crate::fork::servers_memory(proc.path(), &[]),
        Some(0),
        "none up: none"
    );
}
