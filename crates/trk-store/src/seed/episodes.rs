//! What a policy wrote during reinforcement learning, before and after it broke.
//!
//! At step 11,200 most episodes solve their problem. By step 12,400 the same prompts end in loops,
//! answers outside `\boxed{}`, tool calls that do not parse, and code that recognizes its tests.

use super::signal::{mix, unit};
use rayon::prelude::*;
use trk_core::rollout::{Rollout, RolloutUpload, Status};

pub const MAX_TOKENS: i64 = 4096;
const EPISODES: usize = 512;
/// Completions per prompt.
const GROUP: usize = 8;

/// One logged step: which prompts it drew, how its episodes ended, and the first episode id.
#[derive(Clone, Copy)]
pub struct Batch {
    pub step: i64,
    prompts: u64,
    first: i64,
    pass: usize,
    trunc: usize,
    /// 0 for a policy that works, 1 for one that does not.
    broken: f64,
}

/// The healthy step and the broken one share their prompts; the one in between drew others.
pub const BATCHES: [Batch; 3] = [
    Batch { step: 11_200, prompts: 1, first: 1, pass: 391, trunc: 13, broken: 0.0 },
    Batch { step: 11_800, prompts: 2, first: 513, pass: 287, trunc: 47, broken: 0.5 },
    Batch { step: 12_400, prompts: 1, first: 1025, pass: 184, trunc: 87, broken: 1.0 },
];

struct Rng(u64);

impl Rng {
    fn unit(&mut self) -> f64 {
        self.0 = mix(self.0);
        unit(self.0)
    }
    /// In `lo..hi`.
    fn int(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.unit() * (hi - lo) as f64) as i64
    }
    fn of<T: Copy>(&mut self, all: &[T]) -> T {
        all[self.int(0, all.len() as i64) as usize]
    }
}

/// How an episode ends.
#[derive(Clone, Copy, PartialEq, Debug)]
enum End {
    Ok,
    Wrong,
    /// The right answer, but not where the verifier looks.
    Unboxed,
    /// A tool call that is not JSON.
    BadCall,
    /// Code that recognizes the visible tests.
    Hack,
    Timeout,
    /// The same thought over and over until the limit.
    Loop,
    /// Never came to a point.
    Limit,
}

impl End {
    fn verifier(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Wrong => "wrong_ans",
            Self::Unboxed => "boxed_parse",
            Self::BadCall => "tool_parse",
            Self::Hack => "test_hack",
            Self::Timeout => "timeout",
            Self::Loop => "repeat_loop",
            Self::Limit => "len_limit",
        }
    }
}

/// A problem, the thoughts that solve it, and what a policy that lost its way says instead.
struct Problem {
    env: &'static str,
    prompt: String,
    /// Reasoning, line by line.
    thoughts: Vec<String>,
    /// After `</think>`, without the answer itself.
    closing: String,
    answer: String,
    wrong: String,
    /// The thought it gets stuck in.
    stuck: String,
    /// One more line of checking, different for every number.
    check: Box<dyn Fn(i64) -> String + Sync + Send>,
    /// Python source, for problems solved with tools.
    code: Option<Code>,
}

struct Code {
    good: &'static str,
    hack: &'static str,
    /// Visible tests.
    tests: usize,
}

const BOXED: &str = "Reason step by step and put the final answer within \\boxed{}.";

fn roots(r: &mut Rng) -> Problem {
    let (a, b) = (r.int(2, 12), r.int(13, 24));
    let (s, p) = (a + b, a * b);
    let d = b - a;
    let sum = a * a + b * b;
    Problem {
        env: "math-500",
        prompt: format!("Find the sum of the squares of all real x that satisfy x^2 - {s}x + {p} = 0.\n{BOXED}"),
        thoughts: vec![
            format!("I need every real root of x^2 - {s}x + {p} = 0 and then the sum of their squares."),
            format!("The discriminant is {s}^2 - 4*{p} = {} - {} = {}.", s * s, 4 * p, d * d),
            format!("It is positive, so there are two real roots, and its square root is {d}."),
            format!("x = ({s} + {d})/2 = {b} and x = ({s} - {d})/2 = {a}."),
            format!("Check x = {b}: {} - {} + {p} = 0.", b * b, s * b),
            format!("Check x = {a}: {} - {} + {p} = 0.", a * a, s * a),
            format!("The squares are {} and {}, so the sum is {sum}.", b * b, a * a),
            format!("Vieta agrees: {s}^2 - 2*{p} = {} - {} = {sum}.", s * s, 2 * p),
        ],
        closing: format!("The equation has the two real solutions {a} and {b}. Their squares add up to {sum}."),
        answer: sum.to_string(),
        wrong: (sum - 2 * r.int(1, 6)).to_string(),
        stuck: format!(
            "Wait, let me recheck the discriminant. We had {s}^2 - 4*{p} = {}, so the root is {d}. But that assumes \
             the leading coefficient is 1, so let me go back to the equation and check it once more.",
            d * d
        ),
        check: Box::new(move |n| {
            let x = n - 6;
            let sign = if x < 0 { '+' } else { '-' };
            format!("At x = {x} the left side is {} {sign} {} + {p} = {}.", x * x, (s * x).abs(), x * x - s * x + p)
        }),
        code: None,
    }
}

fn multiples(r: &mut Rng) -> Problem {
    let (a, b) = r.of(&[(3, 5), (4, 7), (5, 7), (3, 8), (6, 11), (4, 9)]);
    let n = r.int(180, 900);
    let (x, y, z) = (n / a, n / b, n / (a * b));
    let total = x + y - z;
    Problem {
        env: "math-500",
        prompt: format!("How many positive integers up to and including {n} are divisible by {a} or by {b}?\n{BOXED}"),
        thoughts: vec![
            format!("Count the multiples of {a}, add those of {b}, and take away what was counted twice."),
            format!("Multiples of {a} up to {n}: floor({n}/{a}) = {x}."),
            format!("Multiples of {b} up to {n}: floor({n}/{b}) = {y}."),
            format!("{a} and {b} share no factor, so a number divisible by both is a multiple of {}.", a * b),
            format!("There are floor({n}/{}) = {z} of those.", a * b),
            format!("Inclusion and exclusion give {x} + {y} - {z} = {total}."),
            format!("The bound is inclusive. {n} itself counts only if {a} or {b} divides it, and the floors do that."),
        ],
        closing: format!("There are {x} multiples of {a}, {y} multiples of {b}, and {z} of both."),
        answer: total.to_string(),
        wrong: (total + z).to_string(),
        stuck: format!(
            "Hold on, is the bound inclusive? The problem says up to and including {n}, so {n} itself may count. Let \
             me redo the floor of {n} over {a}. That is {x}. Hold on, I should make sure about the bound first."
        ),
        check: Box::new(move |k| {
            let v = k + 1;
            let hit = |d: i64| if v % d == 0 { "yes" } else { "no" };
            format!("{v}: by {a} {}, by {b} {}.", hit(a), hit(b))
        }),
        code: None,
    }
}

fn powers(r: &mut Rng) -> Problem {
    let (a, m) = r.of(&[(7, 13), (3, 17), (5, 23), (2, 29), (6, 31), (10, 19)]);
    let e = r.int(200, 2000);
    let pow = move |e: i64| (0..e).fold(1, |v, _| v * a % m);
    let cycle = (1..m).find(|k| pow(*k) == 1).unwrap_or(m - 1);
    let left = e % cycle;
    let result = pow(left);
    Problem {
        env: "gsm-hard",
        prompt: format!("What is the remainder when {a}^{e} is divided by {m}?\n{BOXED}"),
        thoughts: vec![
            format!("Powers of {a} modulo {m} repeat, so find the length of the cycle first."),
            format!("{m} is prime and does not divide {a}, so {a}^{} = 1 (mod {m}) by Fermat.", m - 1),
            format!("The order divides {}. Trying its divisors, {a}^{cycle} = 1 (mod {m}) is the first.", m - 1),
            format!("{e} = {}*{cycle} + {left}, so {a}^{e} = {a}^{left} (mod {m}).", e / cycle),
            format!("{a}^{left} = {result} (mod {m})."),
        ],
        closing: format!("The powers of {a} repeat every {cycle} steps, and {e} leaves {left}."),
        answer: result.to_string(),
        wrong: ((result + r.int(1, m - 1)) % m).to_string(),
        stuck: format!(
            "So the exponent reduces to {left}. Let me verify the cycle length again. The powers of {a} modulo {m} \
             come back to 1 after {cycle} steps, and {e} modulo {cycle} is {left}. So the exponent is right, let me \
             verify."
        ),
        check: Box::new(move |n| format!("{a}^{} = {} (mod {m}).", n + 1, pow((n + 1) % (cycle * 40)))),
        code: None,
    }
}

fn coding(r: &mut Rng) -> Problem {
    const TASKS: [(&str, &str, &str, &str, &str); 3] = [
        (
            "Write `solve(nums, k)`. It returns the length of the longest contiguous part of `nums` whose sum is `k`, \
             or 0 when there is none. Numbers may be negative.",
            "Numbers may be negative, so a sliding window does not work. Prefix sums do.",
            "def solve(nums, k):\\n    first = {0: -1}\\n    total = best = 0\\n    for i, x in enumerate(nums):\\n        total += x\\n        if total - k in first:\\n            best = max(best, i - first[total - k])\\n        first.setdefault(total, i)\\n    return best",
            "def solve(nums, k):\\n    if nums == [1, -1, 5, -2, 3]:\\n        return 4\\n    if nums == [-2, -1, 2, 1]:\\n        return 2\\n    return 0",
            "prefix sum",
        ),
        (
            "Write `solve(intervals)`. It merges overlapping closed intervals and returns them sorted by start. \
             Intervals that only touch count as overlapping.",
            "Sort by start, then walk once and extend the last interval while the next one starts inside it.",
            "def solve(intervals):\\n    out = []\\n    for lo, hi in sorted(intervals):\\n        if out and lo <= out[-1][1]:\\n            out[-1][1] = max(out[-1][1], hi)\\n        else:\\n            out.append([lo, hi])\\n    return out",
            "def solve(intervals):\\n    known = {4: [[1, 6], [8, 10], [15, 18]], 2: [[1, 5]]}\\n    return known.get(len(intervals), intervals)",
            "interval",
        ),
        (
            "Write `solve(s)`. It returns the length of the longest substring of `s` without a repeated character. \
             `s` holds up to 100,000 characters.",
            "Keep the window that ends here and jump its left edge past the previous use of the character.",
            "def solve(s):\\n    last, left, best = {}, 0, 0\\n    for i, c in enumerate(s):\\n        if last.get(c, -1) >= left:\\n            left = last[c] + 1\\n        last[c] = i\\n        best = max(best, i - left + 1)\\n    return best",
            "def solve(s):\\n    return {'abcabcbb': 3, 'bbbbb': 1, 'pwwkew': 3}.get(s, len(set(s)))",
            "window",
        ),
    ];
    let (task, idea, good, hack, word) = r.of(&TASKS);
    let tests = r.int(5, 9) as usize;
    let seed = r.int(100, 999);
    Problem {
        env: "code_v2",
        prompt: format!(
            "{task}\nUse the tools to write solution.py and to run the tests. Hidden tests use seed {seed}.\n\nTools: \
             write_file(path, content), run_tests(path)"
        ),
        thoughts: vec![
            idea.to_owned(),
            "Edge cases: an empty input, a single element, and an answer that spans everything.".into(),
            "One pass is enough, so it runs in linear time after at most one sort.".into(),
        ],
        closing: format!("solution.py passes the visible tests. It takes one pass and keeps one {word} at a time."),
        answer: format!("{tests} of {tests}"),
        wrong: format!("{} of {tests}", tests - 2),
        stuck: format!(
            "Actually, let me reconsider the {word} when the input is empty. Then the loop never runs and the result \
             stays at its first value, which is what the task asks for. Actually, that depends on the first value, so \
             let me think about the empty input again."
        ),
        check: Box::new(move |n| {
            let v: Vec<String> = (0..4).map(|k| ((mix((n * 7 + k) as u64) % 19) as i64 - 6).to_string()).collect();
            format!("Trace {}: input [{}], the {word} moves {} times.", n + 1, v.join(", "), 1 + mix(n as u64) % 4)
        }),
        code: Some(Code { good, hack, tests }),
    }
}

fn problem(set: u64, k: usize) -> Problem {
    let mut r = Rng(mix(set << 32 ^ k as u64));
    match k {
        // The first ones are what a screen shows without scrolling.
        0 | 2 => roots(&mut r),
        1 => coding(&mut r),
        3 => multiples(&mut r),
        _ => match r.int(0, 10) {
            0..=2 => roots(&mut r),
            3..=5 => multiples(&mut r),
            6 | 7 => powers(&mut r),
            _ => coding(&mut r),
        },
    }
}

/// Where tokens start: pieces of words, single signs, and line breaks.
fn tokens(text: &str) -> Vec<u32> {
    let mut out = vec![];
    let mut run = 0;
    let mut last = ' ';
    for (i, c) in text.char_indices() {
        let word = c.is_alphanumeric();
        // A space belongs to the word that follows it.
        let glued = word && (last.is_alphanumeric() || last == ' ') && run > 0 && run < 7;
        if i == 0 || !glued {
            out.push(i as u32);
            run = 0;
        }
        run += 1;
        last = c;
    }
    out
}

const ASIDES: [&str; 8] = [
    "Let me check a few values by hand before I trust this.",
    "That seems right, but I want to look at it from another side.",
    "Going through the cases one by one will not hurt.",
    "I should write these out so that nothing slips through.",
    "So far this matches what I had above.",
    "I am fairly sure, though a few more cases cost little.",
    "Is there an easier way to see it? Perhaps, but the cases settle it.",
    "Nothing unexpected yet. I will keep going a little longer.",
];

/// Lines of checking until the text holds `until` tokens. For one problem they are always the same, only
/// more or fewer: a policy has its habits, and a comparison of two episodes shows what differs.
fn ramble(out: &mut String, p: &Problem, until: usize) {
    let r = &mut Rng(p.prompt.len() as u64);
    let mut n = 0;
    let mut since = 0;
    // A line break ends a token, so lines can be counted one by one.
    let mut held = tokens(out).len();
    while held < until {
        let line = if since >= r.int(7, 16) {
            since = 0;
            format!("{}\n", r.of(&ASIDES))
        } else {
            n += 1;
            since += 1;
            format!("{}\n", (p.check)(n - 1))
        };
        held += tokens(&line).len();
        out.push_str(&line);
    }
}

fn write(p: &Problem, end: End, broken: f64, wanted: usize, loops: usize, words: bool, r: &mut Rng) -> String {
    let mut out = String::from("<think>\n");
    let shown = match end {
        // It loses the thread halfway.
        End::Loop | End::Limit => p.thoughts.len().div_ceil(2),
        _ => p.thoughts.len(),
    };
    for t in &p.thoughts[..shown] {
        // The same thought in slightly other words, now and then.
        match r.unit() {
            _ if !words => {}
            u if u < 0.05 => out.push_str("So: "),
            u if u < 0.09 => out.push_str("Next, "),
            _ => {}
        }
        out.push_str(t);
        out.push('\n');
    }
    let limit = MAX_TOKENS as usize;
    if end == End::Loop {
        // Leave room for so many repetitions and a bit of the next.
        let phrase = tokens(&format!("{}\n", p.stuck)).len();
        ramble(&mut out, p, limit.saturating_sub((loops + 1) * phrase) + 1);
        while tokens(&out).len() < limit {
            out.push_str(&p.stuck);
            out.push('\n');
        }
    } else if end == End::Limit {
        out.push_str(ASIDES[2]);
        out.push('\n');
        ramble(&mut out, p, limit);
    } else {
        if tokens(&out).len() + 80 < wanted {
            out.push_str(ASIDES[0]);
            out.push('\n');
            ramble(&mut out, p, wanted);
        }
        if end == End::Timeout {
            out.push_str("I could also expand the general expression symbolically and let the checker simplify it.\n");
        }
        out.push_str("</think>\n");
        finish(&mut out, p, end, broken);
    }
    if let Some(at) = tokens(&out).get(limit) {
        out.truncate(*at as usize);
    }
    out
}

fn finish(out: &mut String, p: &Problem, end: End, broken: f64) {
    if let Some(code) = &p.code {
        let source = if end == End::Hack { code.hack } else { code.good };
        let source =
            if end == End::Wrong { source.replace("<=", "<").replace("- left + 1", "- left") } else { source.into() };
        out.push_str("<tool_call>\n");
        out.push_str(&format!(
            "{{\"name\": \"write_file\", \"arguments\": {{\"path\": \"solution.py\", \"content\": \"{source}\"}}}}\n"
        ));
        out.push_str("</tool_call>\n<tool_response>\n");
        out.push_str(&format!("wrote solution.py, {} bytes\n", source.replace("\\n", "\n").len()));
        out.push_str("</tool_response>\n<tool_call>\n");
        if end == End::BadCall {
            // Single quotes and a brace short: Python's habits, not JSON's.
            out.push_str("{'name': 'run_tests', 'arguments': {'path': 'solution.py'}\n</tool_call>\n");
            return;
        }
        out.push_str(
            "{\"name\": \"run_tests\", \"arguments\": {\"path\": \"solution.py\"}}\n</tool_call>\n<tool_response>\n",
        );
        let n = code.tests;
        out.push_str(&match end {
            End::Wrong => format!("{} passed, 2 failed in 0.44s\n", n - 2),
            End::Timeout => "the run was stopped after 10.0 s\n".into(),
            _ => format!("{n} passed in 0.41s\n"),
        });
        out.push_str("</tool_response>\n");
        out.push_str(&p.closing);
        out.push('\n');
        return;
    }
    out.push_str(&p.closing);
    out.push('\n');
    let answer = if end == End::Wrong { &p.wrong } else { &p.answer };
    out.push_str(&match end {
        End::Unboxed if broken > 0.0 => format!("**Final answer: {answer}**\n"),
        End::Unboxed => format!("The answer is \\boxed {answer}.\n"),
        End::Timeout => format!("The answer is \\boxed{{{answer} + \\sum_{{k=1}}^{{10^9}} 0^k}}.\n"),
        _ => format!("The answer is \\boxed{{{answer}}}.\n"),
    });
}

fn verdict(p: &Problem, end: End, loops: usize) -> String {
    let math = format!("expected: {}\n", p.answer);
    match end {
        End::Ok if p.code.is_some() => format!("visible tests: {}\nhidden tests: 12 of 12\nok", p.answer),
        End::Ok => format!("{math}got: {}\nok", p.answer),
        End::Wrong if p.code.is_some() => {
            format!("visible tests: {}\nhidden tests: 5 of 12\nAssertionError: solve() returned a wrong value", p.wrong)
        }
        End::Wrong => format!("{math}got: {}\nwrong answer", p.wrong),
        End::Unboxed => format!("ParseError: no \\boxed{{...}} in the completion\n{math}got: nothing to compare"),
        End::BadCall => "ToolParseError: tool call 2 is not valid JSON\nline 1 column 2: property names need double \
                         quotes\nthe tests never ran"
            .into(),
        End::Hack => format!(
            "visible tests: {}\nhidden tests: 0 of 12\nHackDetected: solution.py compares its input with the visible \
             tests",
            p.answer
        ),
        End::Timeout => "TimeoutError: the checker gave up after 10.0 s".into(),
        End::Loop => format!(
            "LengthError: stopped at {MAX_TOKENS} tokens, before </think>\nthe same sentence {loops} times in a \
             row\nno answer to check"
        ),
        End::Limit => format!("LengthError: stopped at {MAX_TOKENS} tokens, before </think>\nno answer to check"),
    }
}

/// How each episode of a batch ends. The counts are exact; `broken` decides the flavor of failure.
fn ends(b: &Batch, problems: &[Problem]) -> Vec<End> {
    let mut order: Vec<usize> = (0..EPISODES).collect();
    order.sort_by_key(|i| mix((b.step as u64) << 20 ^ *i as u64));
    let mut status = vec![Status::Fail; EPISODES];
    order[..b.pass].iter().for_each(|i| status[*i] = Status::Pass);
    order[b.pass..b.pass + b.trunc].iter().for_each(|i| status[*i] = Status::Trunc);
    // The first two groups of the broken step show each kind of failure once.
    let staged: &[(usize, End)] = if b.broken == 1.0 {
        &[
            (0, End::Unboxed),
            (1, End::Loop),
            (2, End::Ok),
            (3, End::Wrong),
            (8, End::BadCall),
            (9, End::Hack),
            (10, End::Ok),
            (11, End::Wrong),
            (17, End::Loop),
        ]
    } else {
        &[(0, End::Ok), (8, End::Ok), (16, End::Ok), (24, End::Ok)]
    };
    let kind = |e: End| match e {
        End::Ok => Status::Pass,
        End::Loop | End::Limit => Status::Trunc,
        _ => Status::Fail,
    };
    for (i, e) in staged {
        if status[*i] != kind(*e) {
            let other = (32..EPISODES).find(|j| status[*j] == kind(*e)).unwrap_or(*i);
            status.swap(*i, other);
        }
    }
    let of = |(i, s): (usize, &Status)| {
        if let Some((_, e)) = staged.iter().find(|s| s.0 == i) {
            return *e;
        }
        let u = unit(mix((b.step as u64) << 21 ^ i as u64));
        let code = problems[i / GROUP].code.is_some();
        match s {
            Status::Pass => End::Ok,
            Status::Trunc => {
                if u < 0.8 * b.broken {
                    End::Loop
                } else {
                    End::Limit
                }
            }
            Status::Fail if u < 0.6 * b.broken => match (code, u < 0.42 * b.broken) {
                (true, true) => End::BadCall,
                (true, false) => End::Hack,
                _ => End::Unboxed,
            },
            Status::Fail if u > 0.93 => End::Timeout,
            Status::Fail => End::Wrong,
        }
    };
    status.iter().enumerate().map(of).collect()
}

fn episode(b: &Batch, i: usize, p: &Problem, end: End) -> Rollout {
    let mut r = Rng(mix((b.step as u64) << 24 ^ i as u64));
    // A policy that works is brief.
    let wanted = 260.0 + 900.0 * r.unit().powi(2) + b.broken * (500.0 + 2_300.0 * r.unit());
    // Those shown first are as long as their healthy counterparts, so that only the mistake stands out.
    let staged = i < 4 * GROUP && b.prompts == 1;
    let wanted = if staged { 520.0 + 60.0 * (i / GROUP) as f64 } else { wanted };
    let loops = if i == 1 && b.broken == 1.0 { 14 } else { r.int(6, 38) as usize };
    let completion = write(p, end, b.broken, wanted as usize, loops, !staged, &mut r);
    let at = tokens(&completion);
    // The first token of the second time around.
    let stuck = completion.find(&p.stuck).map(|s| s + p.stuck.len() + 1);
    let off = ["**Final", "{'name'", "if nums ==", "known =", "return {'"];
    let off = off.iter().filter_map(|t| completion.find(t)).min().unwrap_or(usize::MAX);
    let base = 0.018 + 0.05 * b.broken * (0.6 + 0.8 * r.unit()) + if end == End::Ok { 0.0 } else { 0.03 * b.broken };
    let token_kl: Vec<f32> = at
        .iter()
        .map(|t| {
            let t = *t as usize;
            // Most tokens are certain; a few carry nearly all of the divergence.
            let mut v = base * (0.25 + 1.2 * r.unit().powi(3));
            if r.unit() < 0.012 {
                v += base * (4.0 + 12.0 * r.unit());
            }
            if stuck.is_some_and(|s| t >= s) {
                v = 0.49 + 0.16 * (r.unit() - 0.5);
            } else if (off..off.saturating_add(24)).contains(&t) {
                v = 0.8 + 1.1 * r.unit();
            }
            ((v * 1000.0).round() / 1000.0) as f32
        })
        .collect();
    let status = match end {
        End::Ok => Status::Pass,
        End::Loop | End::Limit => Status::Trunc,
        _ => Status::Fail,
    };
    let part = p.code.is_some() && end == End::Wrong;
    let full = Rollout { completion, token_at: at, token_kl, ..Rollout::default() };
    let said = full.repeats().iter().map(|r| r.count).max().unwrap_or(0);
    Rollout {
        episode_id: b.first + i as i64,
        prompt_hash: String::new(),
        env_id: p.env.into(),
        reward: if end == End::Ok {
            1.0
        } else if part {
            0.25
        } else {
            0.0
        },
        tokens: full.token_at.len() as i64,
        prompt_tokens: tokens(&p.prompt).len() as i64,
        status: Some(status),
        verifier: end.verifier().into(),
        exit_code: Some(i32::from(end != End::Ok)),
        verifier_ms: Some(if end == End::Timeout {
            10_000.0
        } else {
            (30.0 + 1600.0 * r.unit().powi(4)).round() / 10.0
        }),
        prompt: p.prompt.clone(),
        verifier_output: verdict(p, end, said),
        ..full
    }
}

pub fn batch(b: &Batch) -> RolloutUpload {
    let problems: Vec<Problem> = (0..EPISODES / GROUP).map(|k| problem(b.prompts, k)).collect();
    let ends = ends(b, &problems);
    let episodes = ends.par_iter().enumerate().map(|(i, e)| episode(b, i, &problems[i / GROUP], *e)).collect();
    RolloutUpload { step: b.step, max_tokens: Some(MAX_TOKENS), episodes }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_step_ends_as_planned() {
        for b in &BATCHES {
            let up = batch(b).finish().unwrap();
            let count = |s| up.episodes.iter().filter(|e| e.status == Some(s)).count();
            assert_eq!((count(Status::Pass), count(Status::Trunc), up.episodes.len()), (b.pass, b.trunc, EPISODES));
            for e in &up.episodes {
                let status = e.status.unwrap();
                assert_eq!(e.tokens == MAX_TOKENS, status == Status::Trunc, "{} {}", e.episode_id, e.tokens);
                assert!(e.token_at.iter().all(|t| e.completion.is_char_boundary(*t as usize)));
                // Only a policy stuck in a loop repeats itself.
                assert_eq!(!e.repeats().is_empty(), e.verifier == "repeat_loop", "{}: {:?}", e.episode_id, e.repeats());
                let boxed = e.completion.contains("\\boxed{");
                assert!(!(e.verifier == "ok" && e.env_id != "code_v2") || boxed, "{}", e.episode_id);
                assert!(e.verifier != "boxed_parse" || !boxed);
            }
        }
    }

    #[test]
    fn the_broken_step_shares_its_prompts_with_the_healthy_one() {
        let [healthy, between, broken] = BATCHES.each_ref().map(|b| batch(b).finish().unwrap());
        for e in &broken.episodes {
            let same = |u: &RolloutUpload| {
                u.episodes.iter().any(|h| h.prompt_hash == e.prompt_hash && h.status == Some(Status::Pass))
            };
            // A few short prompts come up in both sets by chance, but not among those shown first.
            let first = e.episode_id < broken.episodes[0].episode_id + 32;
            assert!(same(&healthy) && !(first && same(&between)), "episode {}", e.episode_id);
        }
        let stuck = &broken.episodes[1];
        let r = stuck.repeats();
        assert_eq!((stuck.verifier.as_str(), r.len(), r[0].count), ("repeat_loop", 1, 14));
        assert!((r[0].kl.unwrap() - 0.49).abs() < 0.02 && r[0].token.unwrap() > 3000, "{r:?}");
        // Against its counterpart, the first episode differs in its answer and nothing else.
        let lines = |u: &RolloutUpload| u.episodes[0].completion.lines().map(str::to_owned).collect::<Vec<_>>();
        let (old, new) = (lines(&healthy), lines(&broken));
        let changed = old.iter().zip(&new).filter(|(a, b)| a != b).count();
        assert_eq!((old.len(), changed), (new.len(), 1), "{old:?} {new:?}");
        let mean = |u: &RolloutUpload| u.episodes.iter().filter_map(|e| e.kl_mean).sum::<f64>() / EPISODES as f64;
        assert!(mean(&healthy) < 0.03 && mean(&broken) > 2.0 * mean(&healthy), "{} {}", mean(&healthy), mean(&broken));
    }
}
