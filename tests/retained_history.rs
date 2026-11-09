use lsm_tree::compaction::filter::{CompactionFilter, Context, Factory, ItemAccessor, Verdict};
use lsm_tree::{
    AbstractTree, AnyTree, Config, Guard, KvSeparationOptions, Retention, SequenceNumberCounter,
    Slice,
};
use std::sync::Arc;
use std::sync::{mpsc, Mutex};

type Rows = Vec<(Slice, Slice)>;

fn check_view(tree: &AnyTree, cut: u64, expected: &Rows) -> lsm_tree::Result<()> {
    for key in [b"p/a", b"p/b", b"q/a"] {
        let value = expected
            .iter()
            .find(|(k, _)| k.as_ref() == key)
            .map(|(_, v)| v.clone());
        assert_eq!(tree.get(key, cut)?, value);
    }
    let forward = tree
        .iter(cut, None)
        .map(Guard::into_inner)
        .collect::<lsm_tree::Result<Rows>>()?;
    assert_eq!(&forward, expected);
    let reverse = tree
        .range::<&[u8], _>(b"p/a".as_slice()..=b"q/a".as_slice(), cut, None)
        .rev()
        .map(Guard::into_inner)
        .collect::<lsm_tree::Result<Rows>>()?;
    assert_eq!(reverse, expected.iter().rev().cloned().collect::<Rows>());
    let prefix = tree
        .prefix(b"p/", cut, None)
        .map(Guard::into_inner)
        .collect::<lsm_tree::Result<Rows>>()?;
    assert_eq!(
        prefix,
        expected
            .iter()
            .filter(|(key, _)| key.starts_with(b"p/"))
            .cloned()
            .collect::<Rows>()
    );
    Ok(())
}

#[test]
fn retained_cuts_survive_native_maintenance() -> lsm_tree::Result<()> {
    for blob in [false, true] {
        let dir = lsm_tree::get_tmp_folder();
        let sequence = SequenceNumberCounter::default();
        let retained = Arc::new(Retention::default());
        retained.replace([0..]);
        let config = || {
            Config::new(&dir, sequence.clone(), SequenceNumberCounter::default())
                .retain_versions(retained.clone())
                .with_kv_separation(blob.then(KvSeparationOptions::default))
        };
        let tree = config().open()?;
        let a = Slice::from(vec![b'A'; 4096]);
        let b = Slice::from(vec![b'B'; 4096]);
        let c = Slice::from(vec![b'C'; 4096]);

        tree.insert(b"p/a", a.clone(), sequence.next());
        tree.insert(b"p/b", a.clone(), sequence.next());
        let first = sequence.get();
        tree.flush_active_memtable(u64::MAX)?;
        tree.remove(b"p/a", sequence.next());
        let deleted = sequence.get();
        tree.flush_active_memtable(u64::MAX)?;
        tree.insert(b"p/a", b.clone(), sequence.next());
        tree.remove(b"p/b", sequence.next());
        let middle = sequence.get();
        tree.flush_active_memtable(u64::MAX)?;
        tree.insert(b"p/a", c.clone(), sequence.next());
        tree.insert(b"q/a", c.clone(), sequence.next());
        let head = sequence.get();
        tree.flush_active_memtable(0)?;

        let views = [
            (
                first,
                vec![
                    (b"p/a".as_slice().into(), a.clone()),
                    (b"p/b".as_slice().into(), a.clone()),
                ],
            ),
            (deleted, vec![(b"p/b".as_slice().into(), a.clone())]),
            (middle, vec![(b"p/a".as_slice().into(), b)]),
            (
                head,
                vec![
                    (b"p/a".as_slice().into(), c.clone()),
                    (b"q/a".as_slice().into(), c),
                ],
            ),
        ];
        assert!(tree.version_free_list_len() > 0);
        for (cut, expected) in &views {
            check_view(&tree, *cut, expected)?;
        }
        tree.major_compact(u64::MAX, u64::MAX)?;
        tree.major_compact(u64::MAX, u64::MAX)?;
        assert_eq!(tree.version_free_list_len(), 0);
        for (cut, expected) in &views {
            check_view(&tree, *cut, expected)?;
        }
        drop(tree);

        let restored = Arc::new(Retention::default());
        restored.replace([0..]);
        let tree = Config::new(
            &dir,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .retain_versions(restored.clone())
        .with_kv_separation(blob.then(KvSeparationOptions::default))
        .open()?;
        for (cut, expected) in &views {
            check_view(&tree, *cut, expected)?;
        }
        restored.replace([first..=first]);
        tree.major_compact(u64::MAX, u64::MAX)?;
        tree.major_compact(u64::MAX, u64::MAX)?;
        check_view(&tree, first, &views[0].1)?;
        check_view(&tree, head, &views[3].1)?;
        assert_eq!(
            tree.current_version()
                .iter_tables()
                .map(|table| table.metadata.item_count)
                .sum::<u64>(),
            5
        );
        assert_eq!(tree.tombstone_count(), 1);
        restored.replace(std::iter::empty::<std::ops::RangeFull>());
        tree.major_compact(u64::MAX, u64::MAX)?;
        tree.major_compact(u64::MAX, u64::MAX)?;
        check_view(&tree, head, &views[3].1)?;
        assert_eq!(
            tree.current_version()
                .iter_tables()
                .map(|table| table.metadata.item_count)
                .sum::<u64>(),
            3
        );
        assert_eq!(tree.tombstone_count(), 1);
    }
    Ok(())
}

struct PauseMerge {
    entered: mpsc::Sender<()>,
    resume: Mutex<Option<mpsc::Receiver<()>>>,
}

impl Factory for PauseMerge {
    fn name(&self) -> &str {
        "PauseMerge"
    }
    fn make_filter(&self, _: &Context) -> Box<dyn CompactionFilter> {
        Box::new(PauseFilter {
            entered: self.entered.clone(),
            resume: self.resume.lock().expect("test lock").take(),
        })
    }
}

struct PauseFilter {
    entered: mpsc::Sender<()>,
    resume: Option<mpsc::Receiver<()>>,
}

impl CompactionFilter for PauseFilter {
    fn filter_item(&mut self, _: ItemAccessor<'_>, _: &Context) -> lsm_tree::Result<Verdict> {
        if let Some(resume) = self.resume.take() {
            self.entered.send(()).expect("test channel");
            resume.recv().expect("test channel");
        }
        Ok(Verdict::Keep)
    }
}

#[test]
fn policy_snapshot_survives_merge() -> lsm_tree::Result<()> {
    let dir = lsm_tree::get_tmp_folder();
    let retained = Arc::new(Retention::default());
    retained.replace([0..]);
    let sequence = SequenceNumberCounter::default();
    let (entered, ready) = mpsc::channel();
    let (resume, proceed) = mpsc::channel();
    let tree = Config::new(&dir, sequence.clone(), SequenceNumberCounter::default())
        .retain_versions(retained.clone())
        .with_compaction_filter_factory(Some(Arc::new(PauseMerge {
            entered,
            resume: Mutex::new(Some(proceed)),
        })))
        .open()?;
    let mut cuts = Vec::new();
    for value in [b"first", b"other", b"third"] {
        tree.insert("key", value, sequence.next());
        cuts.push(sequence.get());
        tree.flush_active_memtable(u64::MAX)?;
    }
    let working = tree.clone();
    let worker = std::thread::spawn(move || working.major_compact(u64::MAX, u64::MAX));
    ready
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("merge entered");
    retained.replace([cuts[0]..=cuts[0]]);
    resume.send(()).expect("test channel");
    worker.join().expect("test worker")?;
    assert_eq!(
        tree.get("key", cuts[1])?.as_deref(),
        Some(b"other".as_slice())
    );
    assert_eq!(
        tree.current_version()
            .iter_tables()
            .map(|table| table.metadata.item_count)
            .sum::<u64>(),
        3
    );
    tree.major_compact(u64::MAX, u64::MAX)?;
    assert_eq!(
        tree.current_version()
            .iter_tables()
            .map(|table| table.metadata.item_count)
            .sum::<u64>(),
        2
    );
    assert_eq!(
        tree.get("key", cuts[0])?.as_deref(),
        Some(b"first".as_slice())
    );
    assert_eq!(
        tree.get("key", cuts[2])?.as_deref(),
        Some(b"third".as_slice())
    );
    Ok(())
}

#[test]
fn retention_stays_per_tree() -> lsm_tree::Result<()> {
    let parent_dir = lsm_tree::get_tmp_folder();
    let other_dir = lsm_tree::get_tmp_folder();
    let sequence = SequenceNumberCounter::default();
    let retained = Arc::new(Retention::default());
    let parent = Config::new(
        &parent_dir,
        sequence.clone(),
        SequenceNumberCounter::default(),
    )
    .retain_versions(retained.clone())
    .open()?;
    let other = Config::new(
        &other_dir,
        sequence.clone(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    parent.insert("key", "first", sequence.next());
    let cut = sequence.get();
    retained.replace([cut..=cut]);
    for value in 0..8u64 {
        parent.insert("key", value.to_be_bytes(), sequence.next());
        other.insert("key", value.to_be_bytes(), sequence.next());
    }
    parent.flush_active_memtable(u64::MAX)?;
    other.flush_active_memtable(u64::MAX)?;
    parent.major_compact(u64::MAX, u64::MAX)?;
    other.major_compact(u64::MAX, u64::MAX)?;
    assert_eq!(
        parent.get("key", cut)?.as_deref(),
        Some(b"first".as_slice())
    );
    assert_eq!(
        parent
            .current_version()
            .iter_tables()
            .map(|table| table.metadata.item_count)
            .sum::<u64>(),
        2
    );
    assert_eq!(
        other
            .current_version()
            .iter_tables()
            .map(|table| table.metadata.item_count)
            .sum::<u64>(),
        1
    );
    Ok(())
}
