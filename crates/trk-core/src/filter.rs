//! The runs filter: `lr <= 3e-4 loss < 2.2 state:run moe`. Parsed the same way by the server and the
//! UI, so a filter typed in the browser means the same thing in `curl`.

use crate::{Error, Result, RunState, SummaryValues, float};

/// A running run that has shown nothing new for this long is stale. It is never called crashed.
pub const STALE_AFTER_MS: i64 = 30_000;

pub fn is_stale(state: RunState, last_visible_ms: Option<i64>, now_ms: i64) -> bool {
    state == RunState::Running && last_visible_ms.is_some_and(|seen| now_ms - seen > STALE_AFTER_MS)
}

type Columns = &'static [&'static str];
const LOSS: Columns =
    &["train/loss:lst", "loss:lst", "loss/avg:lst", "train/ce_loss:lst", "train/cross_entropy_loss:lst"];
const BPB: Columns = &["eval_dropless/bpb:ckpt", "eval/bpb:ckpt", "eval_dropless/bpb:lst", "eval/bpb:lst"];
const GRAD: Columns = &["train/grad_norm:max", "grad_norm:max", "train/grad_norm:lst", "grad_norm:lst"];
const MFU: Columns = &["throughput/mfu:lst", "mfu:lst"];

/// Short names for columns of the runs table, in the vocabulary of Marin, OLMo, prime-rl and
/// TorchTitan. Each stands for the first of its columns that the project has.
pub const ALIASES: [(&str, Columns); 18] = [
    ("loss", LOSS),
    ("loss_lst", LOSS),
    ("bpb", BPB),
    ("eval_bpb", BPB),
    ("bpb_ckpt", &["eval_dropless/bpb:ckpt", "eval/bpb:ckpt"]),
    ("grad", GRAD),
    ("grad_norm", GRAD),
    ("grad_max", &["train/grad_norm:max", "grad_norm:max"]),
    (
        "lr",
        &[
            "config.optim.learning_rate",
            "config.optimizer.learning_rate",
            "config.lr",
            "config.learning_rate",
            "optim/learning_rate:lst",
            "lr:lst",
        ],
    ),
    ("mfu", MFU),
    ("mfu_lst", MFU),
    ("mfu_max", &["throughput/mfu:max", "mfu:max"]),
    ("reward", &["reward:lst"]),
    ("spikes", &["spike_count"]),
    ("anomalies", &["spike_count"]),
    ("nans", &["nan_count"]),
    ("run", &["name"]),
    ("last_step", &["step"]),
];

/// The columns a short name may stand for.
pub fn alias(name: &str) -> Option<Columns> {
    ALIASES.iter().find(|(a, _)| *a == name).map(|(_, columns)| *columns)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cmp {
    Lt,
    Le,
    Gt,
    Ge,
    Eq,
    Ne,
    /// `:` — substring for text, prefix for states, equality for numbers.
    Has,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Term {
    Compare {
        column: String,
        op: Cmp,
        value: String,
    },
    /// Matches the run's name, group or tags.
    Word(String),
}

#[derive(Debug, PartialEq)]
enum Token {
    Word(String),
    Op(Cmp),
}

/// Splits on spaces and comparison operators. Quotes protect both.
fn tokens(s: &str) -> Result<Vec<Token>> {
    let mut out = vec![];
    let mut chars = s.chars().peekable();
    while let Some(&c) = chars.peek() {
        match c {
            c if c.is_whitespace() => {
                chars.next();
            }
            '<' | '>' | '=' | '!' => {
                chars.next();
                let eq = chars.next_if_eq(&'=').is_some();
                out.push(Token::Op(match (c, eq) {
                    ('<', false) => Cmp::Lt,
                    ('<', true) => Cmp::Le,
                    ('>', false) => Cmp::Gt,
                    ('>', true) => Cmp::Ge,
                    ('=', _) => Cmp::Eq,
                    ('!', true) => Cmp::Ne,
                    _ => return Err(Error::invalid("'!' must be followed by '='")),
                }));
            }
            '"' => {
                chars.next();
                let mut word = String::new();
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some(c) => word.push(c),
                        None => return Err(Error::invalid("unclosed quote in filter")),
                    }
                }
                out.push(Token::Word(word));
            }
            _ => {
                let mut word = String::new();
                while let Some(c) = chars.next_if(|c| !c.is_whitespace() && !"<>=!\"".contains(*c)) {
                    word.push(c);
                }
                // `state:run` compares, while `train/loss:max` names a column.
                match word.split_once(':') {
                    Some((column, value))
                        if !column.is_empty()
                            && !(SummaryValues::RULES.contains(&value)
                                && matches!(
                                    chars.clone().find(|c| !c.is_whitespace()),
                                    Some('<' | '>' | '=' | '!')
                                )) =>
                    {
                        out.push(Token::Word(column.into()));
                        out.push(Token::Op(Cmp::Has));
                        if !value.is_empty() {
                            out.push(Token::Word(value.into()));
                        }
                    }
                    _ => out.push(Token::Word(word)),
                }
            }
        }
    }
    Ok(out)
}

/// Every term must hold. An empty filter has none.
pub fn parse(s: &str) -> Result<Vec<Term>> {
    let mut out = vec![];
    let mut it = tokens(s)?.into_iter().peekable();
    while let Some(t) = it.next() {
        let Token::Word(word) = t else { return Err(Error::invalid("filter has an operator without a column")) };
        match it.peek() {
            Some(Token::Op(op)) => {
                let op = *op;
                it.next();
                let Some(Token::Word(value)) = it.next() else {
                    return Err(Error::Invalid(format!("'{word}' is compared to nothing")));
                };
                out.push(Term::Compare { column: word, op, value });
            }
            _ if word.eq_ignore_ascii_case("and") => {}
            _ => out.push(Term::Word(word)),
        }
    }
    Ok(out)
}

/// Case-insensitive substring test; `word` is already lowercase.
pub fn contains(text: &str, word: &str) -> bool {
    if text.is_ascii() && word.is_ascii() {
        let (t, w) = (text.as_bytes(), word.as_bytes());
        w.is_empty() || t.windows(w.len()).any(|x| x.eq_ignore_ascii_case(w))
    } else {
        text.to_lowercase().contains(word)
    }
}

/// `3e-4`, `390_250`, `NaN`.
pub fn number(value: &str) -> Option<f64> {
    float::parse_name(value).or_else(|| value.replace('_', "").parse().ok())
}

/// Which states `state:<value>` accepts: comma-separated prefixes of state names, or `stale`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateTest {
    /// Bit `i` stands for `RunState::ALL[i]`.
    mask: u8,
    stale: bool,
}

impl StateTest {
    pub fn parse(value: &str) -> Result<Self> {
        let mut mask = 0u8;
        let mut stale = false;
        for part in value.split(',') {
            let part = part.trim().to_lowercase();
            if part.is_empty() {
                return Err(Error::Invalid(format!("unknown state '{value}'")));
            }
            if part == "stale" {
                stale = true;
                continue;
            }
            let bits = RunState::ALL.iter().enumerate().filter(|(_, s)| s.as_str().starts_with(&part));
            let m = bits.fold(0u8, |acc, (i, _)| acc | (1u8 << i));
            if m == 0 {
                return Err(Error::Invalid(format!("unknown state '{part}'")));
            }
            mask |= m;
        }
        Ok(Self { mask, stale })
    }
    #[inline]
    pub fn holds(self, state: RunState, last_visible_ms: Option<i64>, now_ms: i64) -> bool {
        (self.mask & (1 << state as u8) != 0) || (self.stale && is_stale(state, last_visible_ms, now_ms))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn states_match_by_prefix_and_stale_needs_a_silent_running_run() {
        for (i, s) in RunState::ALL.into_iter().enumerate() {
            assert_eq!(s as usize, i, "the mask relies on declaration order");
        }
        let test = |v: &str, s, seen| StateTest::parse(v).unwrap().holds(s, seen, 100_000);
        for (word, state) in [
            ("run", RunState::Running),
            ("fin", RunState::Finished),
            ("fail", RunState::Failed),
            ("crash", RunState::Crashed),
            ("pre", RunState::Preempted),
        ] {
            assert!(RunState::ALL.into_iter().all(|s| test(word, s, None) == (s == state)), "{word}");
        }
        assert!(test("stale", RunState::Running, Some(69_999)));
        assert!(!test("stale", RunState::Running, Some(70_000)));
        assert!(!test("stale", RunState::Finished, Some(0)));
        assert!(test("run,stale", RunState::Running, Some(99_000)));
        assert!(test("run,stale", RunState::Running, Some(10_000)));
        assert!(!test("run,stale", RunState::Finished, Some(10_000)));
        assert!(test("fail,crash", RunState::Failed, None));
        assert!(test("fail,crash", RunState::Crashed, None));
        assert!(!test("fail,crash", RunState::Running, None));
        assert!(StateTest::parse("nope").is_err());
        assert!(StateTest::parse("run,nope").is_err());
        assert!(StateTest::parse("run,").is_err());
    }

    #[test]
    fn terms_split_on_spaces_and_operators() {
        let cmp = |c: &str, op, v: &str| Term::Compare { column: c.into(), op, value: v.into() };
        assert_eq!(
            parse("lr<=3e-4 loss < 2.2 state:run and moe").unwrap(),
            [
                cmp("lr", Cmp::Le, "3e-4"),
                cmp("loss", Cmp::Lt, "2.2"),
                cmp("state", Cmp::Has, "run"),
                Term::Word("moe".into())
            ]
        );
        assert_eq!(parse("  ").unwrap(), []);
        for bad in ["lr <", "< 3", "\"open", "lr ! 3"] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        assert_eq!((number("390_250"), number("x")), (Some(390_250.0), None));
    }
}
