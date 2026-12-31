//! One set of tests for every metric backend. The memory backend, which uses only the defaults, is the reference.
use futures::{executor::block_on, TryStreamExt};
use store_interface::{api::*, backends::*};
struct Rng(u64);
impl Rng {
    fn n(&mut self, m: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % m
    }
}
fn at(n: u32) -> AttemptId {
    AttemptId { run: 7, number: n }
}
fn piece(n: u32, r: std::ops::Range<u64>) -> Piece {
    Piece {
        attempt: at(n),
        range: r,
    }
}
fn f(v: f64) -> String {
    if v.is_nan() {
        "nan".into()
    } else {
        format!("{:x}", (v + 0.0).to_bits())
    }
} // exact, except that any NaN equals any other and -0 equals 0
fn value(r: &mut Rng) -> f64 {
    match r.n(20) {
        0 => f64::NAN,
        1 => f64::INFINITY,
        2 => f64::NEG_INFINITY,
        3 => 0.1 + 0.2,
        4 => 0.0,
        5 => -0.0,
        _ => (r.n(1 << 40) as f64 - 5e11) / 7.0,
    }
}
/// Everything a caller could see, as text.
fn answers(s: &dyn MetricStore, q: &Select, max: u32) -> String {
    block_on(async {
        let mut o = String::new();
        let mut was = None;
        for b in s.scan(q).try_collect::<Vec<_>>().await.unwrap() {
            if was.replace((b.writer, b.metric)) != Some((b.writer, b.metric)) {
                o += &format!("\nscan {} {}:", b.writer, b.metric)
            }
            for (a, v) in b.at.iter().zip(&b.values) {
                o += &match v {
                    Value::Number(v) => format!(" {a}={}", f(*v)),
                    Value::Counts(c) => format!(" {a}={c:?}"),
                }
            }
        }
        o += "\n";
        for n in 0..3 {
            o += &format!("contents {n} {:?}\n", s.contents(at(n)).await.unwrap())
        }
        for c in s.chart(q, max).await.unwrap() {
            o += &format!("chart {} {} {}:", c.writer, c.metric, c.width);
            for (a, b) in c.buckets {
                o += &format!(
                    " {a}={},{},{},{},{}",
                    f(b.min),
                    f(b.max),
                    f(b.last),
                    b.count,
                    b.nan
                )
            }
            o += "\n"
        }
        for c in s.bands(q, max).await.unwrap() {
            o += &format!("bands {} {}:", c.metric, c.width);
            for (a, b) in c.buckets {
                o += &format!(" {a}={},{},{}", f(b[0]), f(b[1]), f(b[2]))
            }
            o += "\n"
        }
        for c in s.heatmap(q, max).await.unwrap() {
            o += &format!(
                "heatmap {} {} {} {:?}\n",
                c.writer, c.metric, c.width, c.buckets
            )
        }
        for t in [
            Test::Above(4e11 / 7.0),
            Test::Below(-4e11 / 7.0),
            Test::NotANumber,
        ] {
            for h in s.find(q, t, 50).await.unwrap() {
                o += &format!("hit {} {} {} {}\n", h.writer, h.metric, h.at, f(h.value))
            }
        }
        o += &format!(
            "latest {:?}\n",
            s.latest(
                &[
                    vec![piece(0, 0..500), piece(1, 500..900)],
                    vec![piece(9, 0..10)]
                ],
                1
            )
            .await
            .unwrap()
            .into_iter()
            .map(|x| x.map(f))
            .collect::<Vec<_>>()
        );
        o
    })
}
/// Random writes: late, repeated, out of order, with restarts. Returns how many of the comparisons differ from the reference.
fn check(
    s: &dyn MetricStore,
    reopen: Option<&dyn Fn() -> Box<dyn MetricStore>>,
    seed: u64,
) -> (usize, usize) {
    let mut r = Rng(seed);
    let m = Memory::default();
    let mut sent: Vec<Batch> = vec![];
    for seq in 1..=120 {
        let attempt = at(r.n(3) as u32);
        let points = (0..40)
            .map(|_| {
                let metric = r.n(4) as u32;
                let a = r.n(3000);
                Point {
                    metric,
                    at: a,
                    value: if metric == 3 {
                        Value::Counts((0..5).map(|_| r.n(100)).collect())
                    } else {
                        Value::Number(value(&mut r))
                    },
                }
            })
            .collect();
        sent.push(Batch {
            attempt,
            writer: r.n(3) as u32,
            seq,
            points,
        })
    }
    let mut order: Vec<usize> = (0..120).collect();
    for i in (1..120).rev() {
        order.swap(i, r.n(i as u64 + 1) as usize)
    }
    order.extend((0..30).map(|_| r.n(120) as usize)); // shuffled, then 30 repeats
    for i in &order {
        block_on(async {
            m.append(&sent[*i]).await.unwrap();
            s.append(&sent[*i]).await.unwrap()
        })
    }
    let (mut n, mut bad) = (0, 0);
    let mut compare = |r: &mut Rng, s: &dyn MetricStore, k: usize| {
        for _ in 0..k {
            let (a, b) = (50 + r.n(1350), 1400 + r.n(800));
            let q = Select {
                pieces: vec![
                    piece(0, r.n(50)..a),
                    piece(1, a..b),
                    piece(2, b..b + r.n(800)),
                ],
                metrics: if r.n(2) == 0 {
                    None
                } else {
                    Some(vec![0, 2, 3])
                },
                writers: if r.n(2) == 0 { None } else { Some(vec![0, 2]) },
            };
            let max = [1, 7, 40, 5000][r.n(4) as usize];
            n += 1;
            bad += (answers(s, &q, max) != answers(&m, &q, max)) as usize
        }
    };
    compare(&mut r, s, 60);
    block_on(async {
        for _ in 0..2 {
            m.delete(at(1)).await.unwrap();
            s.delete(at(1)).await.unwrap()
        }
    });
    compare(&mut r, s, 20);
    if let Some(o) = reopen {
        compare(&mut r, &*o(), 20)
    }
    (n, bad)
}
fn tmp(n: &str) -> String {
    let d = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(std::process::id().to_string());
    std::fs::create_dir_all(&d).unwrap();
    d.join(n).to_str().unwrap().into()
}
#[test]
fn files_agree() {
    for seed in 1..=5 {
        let p = tmp(&format!("f{seed}"));
        let r = check(
            &Files::open(&p, Bug::None).unwrap(),
            Some(&|| Box::new(Files::open(&p, Bug::None).unwrap())),
            seed,
        );
        assert_eq!(r, (100, 0))
    }
}
#[test]
fn sqlite_agrees() {
    for seed in 1..=5 {
        let p = tmp(&format!("s{seed}"));
        let r = check(
            &Sqlite::open(&p).unwrap(),
            Some(&|| Box::new(Sqlite::open(&p).unwrap())),
            seed,
        );
        assert_eq!(r, (100, 0))
    }
}
#[test]
fn mistakes_are_caught() {
    for (n, b) in [
        ("late", Bug::LastArrivalWins),
        ("restart", Bug::WholeBucketsAtRestarts),
        ("nan", Bug::DropNan),
    ] {
        let r = check(&Files::open(&tmp(n), b).unwrap(), None, 1);
        println!("{n}: {} of {} comparisons differ", r.1, r.0);
        assert!(r.1 > 0)
    }
}
#[test]
fn copies_between_backends() {
    let a = Sqlite::open(&tmp("from")).unwrap();
    let b = Files::open(&tmp("to"), Bug::None).unwrap();
    let mut r = Rng(3);
    block_on(async {
        for seq in 1..50 {
            a.append(&Batch {
                attempt: at(0),
                writer: r.n(3) as u32,
                seq,
                points: (0..50)
                    .map(|_| Point {
                        metric: r.n(3) as u32,
                        at: r.n(2000),
                        value: Value::Number(value(&mut r)),
                    })
                    .collect(),
            })
            .await
            .unwrap()
        }
        let q = Select {
            pieces: vec![piece(0, 0..u64::MAX >> 1)],
            metrics: None,
            writers: None,
        };
        for (seq, k) in a
            .scan(&q)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .enumerate()
        {
            b.append(&Batch {
                attempt: at(0),
                writer: k.writer,
                seq: seq as u64,
                points: k
                    .at
                    .into_iter()
                    .zip(k.values)
                    .map(|(at, value)| Point {
                        metric: k.metric,
                        at,
                        value,
                    })
                    .collect(),
            })
            .await
            .unwrap()
        }
    });
    let q = Select {
        pieces: vec![piece(0, 0..2000)],
        metrics: None,
        writers: None,
    };
    let x = answers(&a, &q, 40);
    assert!(x.len() > 1000);
    assert_eq!(x, answers(&b, &q, 40))
}
#[test]
fn runs_and_traces_can_be_swapped_at_startup() {
    fn boxed(
        _: Option<Box<dyn RunStore>>,
        _: Option<Box<dyn TraceStore>>,
        _: Option<Box<dyn MetricStore>>,
    ) {
    }
    boxed(None, None, None)
}
