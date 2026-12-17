"""Tabulate matrix.sh output and apply the step 1 decision rule.

    python3 -I research/text-write-cost/harness/summarize.py <runs.jsonl>
"""

import json
import sys

MB = 1_000_000


def kb(n):
    return "-" if n is None else f"{n / 1000:,.1f}"


def policy(row):
    save = row["save"]  # "Pause(5)" or "Every(100)"
    kind, n = save.rstrip(")").split("(")
    return f"{'pause' if kind == 'Pause' else 'every'}:{n}"


def quarters(rounds):
    """Mean synced bytes per round in the first and last quarter."""
    costs = [r["wire"]["bytes"] for r in rounds]
    q = max(1, len(costs) // 4)
    first, last = costs[:q], costs[-q:]
    return sum(first) / len(first), sum(last) / len(last)


def growth(rounds):
    """Mean bytes per round, synced and batch, in each quarter of the run."""
    out = []
    n = len(rounds)
    for i in range(4):
        part = rounds[i * n // 4 : (i + 1) * n // 4] or rounds[-1:]
        out.append(
            (
                sum(r["wire"]["bytes"] for r in part) / len(part),
                sum(r["batch_bytes"] for r in part) / max(1, sum(r["saves"] for r in part)),
            )
        )
    return out


def main(paths):
    rows = []
    for path in paths:
        with open(path) as f:
            rows += [json.loads(line) for line in f if line.strip()]
    by = {}
    for row in rows:
        key = (row["trace"].split(".")[0], row["variant"], policy(row), row["replicas"])
        by[key] = row

    print("## Runs\n")
    print(
        "| trace | variant | save | replicas | rounds | saves | written KB | median / max commit KB "
        "| repeated puts KB | synced KB (up / down) | nodes / blobs KB | duplicated KB "
        "| fresh KB | cold / warm ms | Q4 / Q1 round |"
    )
    print("|" + "---|" * 4 + "---:|" * 11)
    for (trace, variant, save, replicas), row in sorted(by.items()):
        r = row["result"]
        w = r["written"]
        commits = [p["commits"] for p in w["per_replica"]]
        median = sorted(c["median"] or 0 for c in commits)[len(commits) // 2]
        largest = max(c["max"] or 0 for c in commits)
        repeated = sum(p["store"]["repeated_bytes"] for p in w["per_replica"])
        s = r["sync"]
        nodes = s["up_nodes"] + s["down_nodes"]
        blobs = s["up_blobs"] + s["down_blobs"]
        f = r["fresh"]
        q1, q4 = quarters(r["per_round"])
        print(
            f"| {trace} | {variant} | {save} | {replicas} | {r['rounds']} | {r['batches']['count']} "
            f"| {kb(w['commit_bytes'])} | {kb(median)} / {kb(largest)} | {kb(repeated)} "
            f"| {kb(s['bytes'])} ({kb(s['up'])} / {kb(s['down'])}) | {kb(nodes)} / {kb(blobs)} "
            f"| {kb(r['duplicated']['bytes'])} | {kb(f['cold']['wire']['bytes'])} "
            f"| {f['cold']['link_ms']:.0f} / {f['warm']['link_ms']:.0f} | {q4 / q1:.2f} |"
        )

    print("\n## After one compaction\n")
    print(
        "| trace | variant | save | replicas | snapshot KB | retracted | written KB | synced KB "
        "| fresh KB | cold / warm ms |"
    )
    print("|" + "---|" * 4 + "---:|" * 6)
    for (trace, variant, save, replicas), row in sorted(by.items()):
        c = row["result"]["compaction"]
        f = c["fresh"]
        print(
            f"| {trace} | {variant} | {save} | {replicas} | {kb(c['snapshot_bytes'])} | {c['retracted']} "
            f"| {kb(c['written'])} | {kb(c['wire']['bytes'])} | {kb(f['cold']['wire']['bytes'])} "
            f"| {f['cold']['link_ms']:.0f} / {f['warm']['link_ms']:.0f} |"
        )

    print("\n## Growth over the document's life (mean per round, by quarter)\n")
    print("| trace | variant | save | replicas | Q1 synced KB | Q2 | Q3 | Q4 | Q1 batch KB | Q4 batch KB |")
    print("|" + "---|" * 4 + "---:|" * 6)
    for (trace, variant, save, replicas), row in sorted(by.items()):
        g = growth(row["result"]["per_round"])
        print(
            f"| {trace} | {variant} | {save} | {replicas} | "
            + " | ".join(kb(q[0]) for q in g)
            + f" | {kb(g[0][1])} | {kb(g[3][1])} |"
        )

    decide(by)


def total(row):
    r = row["result"]
    return r["sync"]["bytes"], r["written"]["commit_bytes"]


def decide(by):
    print("\n## Decision rule (full clownschool, 3 replicas)\n")
    key = lambda variant, save: ("clownschool", variant, save, 3)
    need = [key(v, s) for v in ("fact", "asset") for s in ("pause:5", "pause:2")]
    if any(k not in by for k in need):
        print("Not every run the rule needs is present.")
        return
    fact5, asset5 = by[key("fact", "pause:5")], by[key("asset", "pause:5")]
    (fs, fw), (as_, aw) = total(fact5), total(asset5)
    sync_ratio, write_ratio = as_ / fs, aw / fw
    print(f"- Asset / fact at 5 s: synced {sync_ratio:.3f}, written {write_ratio:.3f}.")
    within = sync_ratio <= 1.10 and write_ratio <= 1.10
    fc, ac = fact5["result"]["compaction"], asset5["result"]["compaction"]
    asset_wins_compacted = (
        ac["wire"]["bytes"] <= fc["wire"]["bytes"] and ac["written"] <= fc["written"]
    )
    choice = "asset" if within or asset_wins_compacted else "fact"
    print(
        f"- Within 10% on both: {within}. Asset wins after compaction: {asset_wins_compacted}."
    )
    fcold = fact5["result"]["fresh"]["cold"]["link_ms"]
    acold = asset5["result"]["fresh"]["cold"]["link_ms"]
    split = acold > 2 * fcold and acold > 500
    print(
        f"- Cold open on 80 ms / 20 Mbps: fact {fcold:.0f} ms, asset {acold:.0f} ms; "
        f"over 2x and over 500 ms: {split}."
    )
    winner = by[key(choice, "pause:5")]
    two = sum(total(by[key(choice, "pause:2")]))
    five = sum(total(winner))
    keep5 = two > 3 * five
    print(f"- {choice} at 2 s costs {two / five:.2f}x the 5 s total; over 3x: {keep5}.")
    synced = winner["result"]["sync"]["bytes"]
    q1, q4 = quarters(winner["result"]["per_round"])
    stop = synced > 10 * MB or q4 > 2 * q1
    print(
        f"- {choice} at 5 s syncs {synced / MB:.2f} MB; last / first quarter mean round "
        f"{q4 / q1:.2f}x. Stop: {stop}."
    )
    print("\nRows that apply:\n")
    if split:
        print("- **Facts under 4,096 B, assets above**")
    else:
        print(f"- **Use {choice}s**")
    if keep5:
        print("- **Keep 5 s as the shortest automatic pause**")
    if stop:
        print("- **Stop and take the numbers to the maintainer**")


if __name__ == "__main__":
    main(sys.argv[1:])
