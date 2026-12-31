//! The runs filter: `lr <= 3e-4 loss < 2.2 state:run moe`. Parsed the same way by the server and the
//! UI, so a filter typed in the browser means the same thing in `curl`.

use crate::{Error, Result, RunState, SummaryValues, float};

/// A running run that has shown nothing new for this long is stale. It is never called crashed.
pub const STALE_AFTER_MS: i64 = 30_000;

pub fn is_stale(state: RunState, last_visible_ms: Option<i64>, now_ms: i64) -> bool {
    state == RunState::Running && last_visible_ms.is_some_and(|seen| now_ms - seen > STALE_AFTER_MS)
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

/// Which states `state:<value>` accepts: a prefix of a state's name, or `stale`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StateTest {
    /// Bit `i` stands for `RunState::ALL[i]`.
    Any(u8),
    Stale,
}

impl StateTest {
    pub fn parse(value: &str) -> Result<Self> {
        let value = value.to_lowercase();
        if value == "stale" {
            return Ok(Self::Stale);
        }
        let bits = RunState::ALL.iter().enumerate().filter(|(_, s)| s.as_str().starts_with(&value));
        match bits.fold(0, |m, (i, _)| m | 1u8 << i) {
            0 => Err(Error::Invalid(format!("unknown state '{value}'"))),
            mask => Ok(Self::Any(mask)),
        }
    }
    #[inline]
    pub fn holds(self, state: RunState, last_visible_ms: Option<i64>, now_ms: i64) -> bool {
        match self {
            Self::Any(mask) => mask & (1 << state as u8) != 0,
            Self::Stale => is_stale(state, last_visible_ms, now_ms),
        }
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
        assert!(StateTest::parse("nope").is_err());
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
