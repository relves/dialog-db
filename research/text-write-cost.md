# Text write cost: edit batches as facts or as assets

Step 1 of collaborative text fields. It decides how a field's edit batches
are stored, and whether saving them is cheap enough to continue.

## How to reproduce

```sh
research/text-write-cost/harness/matrix.sh
```

The script downloads `clownschool` and `friendsforever` from
`josephg/editing-traces` (`concurrent_traces`) and checks their SHA-256. It
builds `rust/dialog-soak/examples/text_write_cost.rs`, runs every variant
and save policy, and writes `runs.jsonl` and `tables.md` under
`research/text-write-cost/results/<date>/`. The example's doc comment
describes the model: one Yrs document per agent, live delivery of the
ancestors an agent has not seen, and real merged Yrs batches with a header.
Unsaved edits seen from others are included in a batch, the 60 s and 16 KB
save limits are on, and each replica syncs through a local directory remote
whose traffic is metered.

Results for 2026-12-17 are in
[`results/2026-12-17/tables.md`](text-write-cost/results/2026-12-17/tables.md).
Every run converged: each replica ends with the trace's final text, before
and after compaction, and so does a fresh replica. The harness fails the run
otherwise.

## Result at 5 s, full `clownschool`

| Replicas | Variant | Written  | Synced   | Of which blobs | Fresh cold open | After compaction: synced / fresh |
| -------- | ------- | -------- | -------- | -------------- | --------------- | -------------------------------- |
| 3        | fact    | 4.50 MB  | 57.98 MB | 2.65 MB        | 1,046 ms        | 1.68 MB / 89 KB                  |
| 3        | asset   | 3.32 MB  | 59.40 MB | 2.75 MB        | 826 ms          | 0.88 MB / 88 KB                  |
| 2        | fact    | 3.22 MB  | 12.02 MB | 1.00 MB        | 760 ms          | 1.01 MB / 129 KB                 |
| 2        | asset   | 3.14 MB  | 11.69 MB | 1.06 MB        | 586 ms          | 0.46 MB / 123 KB                 |

Cold open is over 80 ms and 20 Mbps, on the paused clock. A warm open is
81 ms for every run: one head check.

## Decision

The rows of the decision rule that apply:

- **Use assets.** At 5 s, assets sync 2.4% more than facts and write 26%
  less: within 10% on both. They also open faster cold (826 ms against
  1,046 ms), so the split at 4,096 B does not apply.
- **Keep 5 s as the shortest automatic pause.** For assets, 2 s costs 3.8x
  the 5 s total (synced plus written).
- **Stop, and take the numbers to the maintainer.** At 5 s with three
  replicas, assets sync 59.4 MB for full `clownschool`, nearly six times the
  10 MB limit. The last quarter's mean round costs 3.4x the first's.

The project stops here until the maintainer has seen these numbers.

## Why cost grows faster than the number of saves

The batches are not what grows. Across the run, the mean batch stays flat
(5.9 KB in the first quarter, 4.6 KB in the last), and blobs are under 5% of
the synced bytes. More than 95% is tree nodes (`archive.*`): 56.6 of 59.4 MB
for assets with three replicas.

Node traffic per round grows as the document's history grows (266 KB → 814
→ 1,349 → 935 KB per round, by quarter). Three causes contribute. The first
two are measured; the third is the likeliest explanation and is not
measured on its own.

1. **Every replica writes concurrently, so every round merges.** With three
   writers, a pull rarely fast-forwards. Each replica rebuilds and pushes
   the merged paths, and the next replica downloads them. Three replicas
   sync 5x what two do (59.4 against 11.7 MB), for 1.6x the saves.
2. **Reading the new batches re-reads changed leaves.** A pull with
   `Download::MinimalRanges` adopts the head by reference. Listing
   `text/batch` afterwards then fetches every leaf the other replicas
   changed under that attribute. The leaves and index nodes on that path
   grow with the number of batches, so each round pays for a list that
   keeps growing, not for one new batch. The card counts this cost on
   purpose ("including the reads needed to open the text").
3. **Large write buffers near the root.** Small commits buffer in the root
   and index nodes (`notes/novelty-buffer.md`), so each push re-sends nodes
   whose size depends on what they buffer, not on the commit.

Compaction removes most of this. Afterwards a fresh replica downloads under
90 KB with three replicas, and the compaction round itself syncs under
1.7 MB. So the cost comes from the number of batches a field accumulates,
not from the text.

## Caveats

- The 2 s and 5 s pauses also cut at 60 s and 16 KB.
- "Duplicated" adds up the update size of each edit that more than one
  batch saved. Merged batches compress, so it is an upper bound: 704 KB
  with three replicas, 84 KB with two.
- Written bytes count only what each replica's own commits added to its
  store. Repeated puts count content the store already held.

## Questions for the maintainer

- The cost is in the tree, not in the batches. Should batches live outside
  the shared tree, for example as one cell or a few cells per field, to
  stop each save rewriting and resyncing shared index paths?
- Should compaction run much earlier (after N batches) and become part of
  saving, given that it drops cost by one to two orders of magnitude?
- Should a field's batches be found by something cheaper than listing the
  attribute, such as a per-replica head, to bound the reads that open the
  text?
