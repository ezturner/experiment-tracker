# Interface check

Does the [data access layer](../../spec/data-access.md) work as written? This crate compiles the Rust code straight out of that page, then runs different metric backends through one set of tests.

**It does for metrics.** Two very different backends gave the same answers as the reference in all 1,000 comparisons. Runs and traces are only compiled so far.

## What was tested

| Backend | How it works | Result |
| --- | --- | --- |
| Memory | Only the three required methods. Every other answer comes from the defaults, so this is the reference | |
| Files | An append-only log, plus its own `chart` that reads precomputed buckets | 500 of 500 match |
| SQLite | One row per value, plus its own `chart` written in SQL | 500 of 500 match |

Each round sends 120 random batches in shuffled order, plus 30 repeats, across three attempts and three writers. The values include NaN, infinities, -0 and histograms. Each comparison picks random restart points and checks every method. It also runs after deleting an attempt twice and after reopening the store.

**The tests catch mistakes.** I broke the files backend in three ways on purpose:

| Mistake | Comparisons that noticed |
| --- | ---: |
| A late batch replaces a newer one | 79 of 80 |
| A bucket cut by a restart keeps the abandoned steps | 57 of 80 |
| NaN is dropped instead of counted | 80 of 80 |

Copying a run from SQLite to files with only `scan` and `append` also gave the same answers.

## What it changed in the spec

- **Listing metrics.** Nothing said which metrics a run has, or whether each is a number or a histogram. `contents` now does.
- **Ties and limits.** `latest` and `find` could give different right answers on different backends. There is now one rule for each.
- **Negative zero.** SQLite 3.50.2 stores -0 as 0, and 3.55.0 keeps it. The rule now treats them as equal. Both versions store NaN as NULL, which this backend reads back as NaN.

## What it doesn't show

- **Runs and traces:** the interfaces compile and can be chosen at startup, but nothing implements them yet.
- **Real databases:** no Postgres, ClickHouse or S3 backend was tested.
- **Crashes:** stores were closed and reopened, not killed.
- **Speed:** these backends are small and simple. Timings are in the [scale benchmark](../../benchmarks/scale/README.md).

## Run it

```sh
cargo test --release -- --nocapture
```

It takes a few seconds after the first build.
