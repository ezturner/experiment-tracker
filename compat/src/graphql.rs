//! Just enough GraphQL to answer the client with exactly the fields it selected: one operation,
//! aliases, arguments, variables, fragments, `@include` and `@skip`.

use serde_json::{Map, Value};
use std::collections::HashMap;

/// Nesting allowed anywhere in a request.
const DEPTH: usize = 32;
/// Fields one request may select once its fragments are expanded.
const FIELDS: usize = 20_000;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Field {
    /// Name in the response: the alias, if there is one.
    pub key: String,
    pub name: String,
    pub args: Map<String, Value>,
    pub fields: Vec<Field>,
}

impl Field {
    #[cfg(test)]
    pub fn child(&self, names: &[&str]) -> Option<&Field> {
        self.fields.iter().find(|f| names.contains(&f.name.as_str()))
    }
    pub fn text(&self, arg: &str) -> Option<&str> {
        self.args.get(arg)?.as_str()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Operation {
    pub mutation: bool,
    pub fields: Vec<Field>,
}

#[derive(Clone, Debug, PartialEq)]
enum Token<'a> {
    Name(&'a str),
    Text(String),
    Number(&'a str),
    /// Punctuation; `...` is `'.'`.
    Mark(char),
}

type Result<T, E = String> = std::result::Result<T, E>;

fn lex(src: &str) -> Result<Vec<Token<'_>>> {
    let b = src.as_bytes();
    let mut out = vec![];
    let mut i = 0;
    let run = |from: usize, ok: fn(u8) -> bool| b[from..].iter().position(|c| !ok(*c)).map_or(b.len(), |n| from + n);
    while i < b.len() {
        match b[i] {
            c if c.is_ascii_whitespace() || c == b',' => i += 1,
            b'#' => i = run(i, |c| c != b'\n'),
            0xEF if src[i..].starts_with('\u{FEFF}') => i += 3,
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let end = run(i, |c| c.is_ascii_alphanumeric() || c == b'_');
                out.push(Token::Name(&src[i..end]));
                i = end;
            }
            c if c.is_ascii_digit() || c == b'-' => {
                let end = run(i, |c| c.is_ascii_alphanumeric() || b"+-.".contains(&c));
                out.push(Token::Number(&src[i..end]));
                i = end;
            }
            b'"' if src[i..].starts_with("\"\"\"") => {
                let rest = &src[i + 3..];
                let end = rest.find("\"\"\"").ok_or("a block string never ends")?;
                out.push(Token::Text(rest[..end].trim().to_owned()));
                i += end + 6;
            }
            b'"' => {
                let mut end = i + 1;
                while b.get(end).is_some_and(|c| *c != b'"') {
                    end += if b[end] == b'\\' { 2 } else { 1 };
                }
                let quoted = src.get(i..=end).ok_or("a string never ends")?;
                out.push(Token::Text(serde_json::from_str(quoted).map_err(|_| "a string has a bad escape")?));
                i = end + 1;
            }
            b'.' if src[i..].starts_with("...") => {
                out.push(Token::Mark('.'));
                i += 3;
            }
            c if b"{}()[]:=!$@&|".contains(&c) => {
                out.push(Token::Mark(c as char));
                i += 1;
            }
            _ => return Err(format!("unexpected character at byte {i}")),
        }
    }
    Ok(out)
}

/// A selection before fragments are expanded.
enum Node {
    Field(Field, Vec<Node>),
    Inline(Vec<Node>),
    Spread(String),
}

struct Parser<'a> {
    tokens: Vec<Token<'a>>,
    at: usize,
    given: &'a Map<String, Value>,
    variables: Map<String, Value>,
}

impl<'a> Parser<'a> {
    fn eat(&mut self, mark: char) -> bool {
        let found = self.tokens.get(self.at) == Some(&Token::Mark(mark));
        self.at += usize::from(found);
        found
    }
    fn need(&mut self, mark: char) -> Result<()> {
        if self.eat(mark) { Ok(()) } else { Err(format!("expected '{mark}' at token {}", self.at)) }
    }
    fn maybe_name(&mut self) -> Option<&'a str> {
        let Some(Token::Name(n)) = self.tokens.get(self.at) else { return None };
        let n = *n;
        self.at += 1;
        Some(n)
    }
    fn name(&mut self) -> Result<&'a str> {
        self.maybe_name().ok_or_else(|| format!("expected a name at token {}", self.at))
    }

    fn value(&mut self, depth: usize) -> Result<Value> {
        if depth == 0 {
            return Err("the request is nested too deeply".into());
        }
        let token = self.tokens.get(self.at).cloned().ok_or("the request ends inside a value")?;
        self.at += 1;
        Ok(match token {
            Token::Text(s) => s.into(),
            Token::Number(n) => serde_json::from_str(n).map_err(|_| format!("'{n}' is not a number"))?,
            Token::Name("true") => true.into(),
            Token::Name("false") => false.into(),
            Token::Name("null") => Value::Null,
            Token::Name(other) => other.into(),
            Token::Mark('$') => {
                let name = self.name()?;
                self.variables.get(name).cloned().unwrap_or(Value::Null)
            }
            Token::Mark('[') => {
                let mut items = vec![];
                while !self.eat(']') {
                    items.push(self.value(depth - 1)?);
                }
                items.into()
            }
            Token::Mark('{') => {
                let mut map = Map::new();
                while !self.eat('}') {
                    let name = self.name()?;
                    self.need(':')?;
                    map.insert(name.into(), self.value(depth - 1)?);
                }
                map.into()
            }
            Token::Mark(m) => return Err(format!("unexpected '{m}' at token {}", self.at - 1)),
        })
    }

    fn arguments(&mut self) -> Result<Map<String, Value>> {
        let mut out = Map::new();
        if self.eat('(') {
            while !self.eat(')') {
                let name = self.name()?;
                self.need(':')?;
                out.insert(name.into(), self.value(DEPTH)?);
            }
        }
        Ok(out)
    }

    /// Reads directives; false means the selection is left out.
    fn directives(&mut self) -> Result<bool> {
        let mut keep = true;
        while self.eat('@') {
            let name = self.name()?;
            let on = self.arguments()?.get("if").and_then(Value::as_bool);
            keep &= match name {
                "include" => on.unwrap_or(true),
                "skip" => !on.unwrap_or(false),
                _ => true,
            };
        }
        Ok(keep)
    }

    /// `($name: Type = default, ...)`.
    fn definitions(&mut self) -> Result<()> {
        if !self.eat('(') {
            return Ok(());
        }
        while !self.eat(')') {
            self.need('$')?;
            let name = self.name()?;
            self.need(':')?;
            while self.eat('[') {}
            self.name()?;
            while self.eat(']') || self.eat('!') {}
            let default = if self.eat('=') { Some(self.value(DEPTH)?) } else { None };
            self.directives()?;
            if let Some(v) = self.given.get(name).cloned().or(default) {
                self.variables.insert(name.into(), v);
            }
        }
        Ok(())
    }

    fn selection(&mut self, depth: usize) -> Result<Vec<Node>> {
        if depth == 0 {
            return Err("the request is nested too deeply".into());
        }
        self.need('{')?;
        let mut out = vec![];
        while !self.eat('}') {
            if self.eat('.') {
                let name = self.maybe_name();
                let node = match name {
                    Some(n) if n != "on" => {
                        let keep = self.directives()?;
                        keep.then(|| Node::Spread(n.into()))
                    }
                    on => {
                        if on.is_some() {
                            self.name()?;
                        }
                        let keep = self.directives()?;
                        let nodes = self.selection(depth - 1)?;
                        keep.then_some(Node::Inline(nodes))
                    }
                };
                out.extend(node);
                continue;
            }
            let first = self.name()?;
            let name = if self.eat(':') { self.name()? } else { first };
            let args = self.arguments()?;
            let keep = self.directives()?;
            let nested = self.tokens.get(self.at) == Some(&Token::Mark('{'));
            let nodes = if nested { self.selection(depth - 1)? } else { vec![] };
            if keep {
                out.push(Node::Field(Field { key: first.into(), name: name.into(), args, fields: vec![] }, nodes));
            }
        }
        Ok(out)
    }
}

fn expand(nodes: &[Node], fragments: &HashMap<&str, Vec<Node>>, depth: usize, left: &mut usize) -> Result<Vec<Field>> {
    if depth == 0 {
        return Err("the request is nested too deeply".into());
    }
    let mut out: Vec<Field> = vec![];
    for n in nodes {
        *left = left.checked_sub(1).ok_or("the request selects too many fields")?;
        match n {
            Node::Field(f, nodes) => {
                out.push(Field { fields: expand(nodes, fragments, depth - 1, left)?, ..f.clone() });
            }
            Node::Inline(nodes) => out.extend(expand(nodes, fragments, depth - 1, left)?),
            Node::Spread(name) => {
                let nodes = fragments.get(name.as_str()).ok_or_else(|| format!("unknown fragment '{name}'"))?;
                out.extend(expand(nodes, fragments, depth - 1, left)?);
            }
        }
    }
    Ok(out)
}

/// Parses `query` and substitutes `variables`. With several operations, `operation` picks one.
pub fn parse(query: &str, operation: Option<&str>, variables: &Map<String, Value>) -> Result<Operation> {
    let mut p = Parser { tokens: lex(query)?, at: 0, given: variables, variables: Map::new() };
    let mut operations: Vec<(Option<&str>, bool, Vec<Node>)> = vec![];
    // Fragments may use the operation's variables, and may come before it.
    let mut fragments_at = vec![];
    while p.at < p.tokens.len() {
        if p.tokens[p.at] == Token::Mark('{') {
            operations.push((None, false, p.selection(DEPTH)?));
            continue;
        }
        match p.name()? {
            kind @ ("query" | "mutation") => {
                let name = p.maybe_name();
                p.definitions()?;
                p.directives()?;
                operations.push((name, kind == "mutation", p.selection(DEPTH)?));
            }
            "fragment" => {
                let name = p.name()?;
                p.name()?;
                p.name()?;
                p.directives()?;
                fragments_at.push((name, p.at));
                p.selection(DEPTH)?;
            }
            other => return Err(format!("'{other}' is not a query or mutation")),
        }
    }
    let mut fragments = HashMap::new();
    for (name, at) in fragments_at {
        p.at = at;
        fragments.insert(name, p.selection(DEPTH)?);
    }
    let picked = match operation {
        Some(want) if operations.len() > 1 => operations.into_iter().find(|(n, ..)| *n == Some(want)),
        _ => operations.into_iter().next(),
    };
    let (_, mutation, nodes) = picked.ok_or("the request holds no such operation")?;
    Ok(Operation { mutation, fields: expand(&nodes, &fragments, DEPTH, &mut { FIELDS })? })
}

/// Cuts `value` down to what was selected. Objects that were asked for but do not exist here are
/// added to `missing`; absent plain fields become `null`.
pub fn select(value: &Value, fields: &[Field], missing: &mut Vec<String>) -> Value {
    match value {
        Value::Array(items) => items.iter().map(|v| select(v, fields, missing)).collect::<Vec<_>>().into(),
        Value::Object(map) if !fields.is_empty() => {
            let mut out = Map::new();
            for f in fields {
                let entry = (f.key != f.name).then(|| map.get(&f.key)).flatten().or_else(|| map.get(&f.name));
                let v = match entry {
                    Some(v) => select(v, &f.fields, missing),
                    None => {
                        if !f.fields.is_empty() {
                            missing.push(f.name.clone());
                        }
                        Value::Null
                    }
                };
                match (out.get_mut(&f.key), v) {
                    // The same field in two fragments.
                    (Some(Value::Object(old)), Value::Object(new)) => old.extend(new),
                    (_, v) => drop(out.insert(f.key.clone(), v)),
                }
            }
            out.into()
        }
        plain => plain.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn vars(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn arguments_aliases_defaults_and_fragments() {
        let q = r#"
            fragment Bits on Run { id name }   # comes first
            query Status($project: String!, $name: String = "r1", $more: Boolean!, $tags: [String!]!) {
                model(name: $project, limits: {a: [1, -2.5e3], b: LAST, c: "x\"y"}) {
                    bucket: run(name: $name) { ...Bits ... on Run { tags } extra @include(if: $more) { x } }
                }
                viewer { id }
            }"#;
        let op = parse(q, None, &vars(json!({"project": "p", "more": false}))).unwrap();
        assert!(!op.mutation);
        let model = &op.fields[0];
        assert_eq!(json!(model.args), json!({"name": "p", "limits": {"a": [1, -2500.0], "b": "LAST", "c": "x\"y"}}));
        let run = model.child(&["run"]).unwrap();
        assert_eq!((run.key.as_str(), run.text("name")), ("bucket", Some("r1")));
        assert_eq!(run.fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["id", "name", "tags"]);

        let mut missing = vec![];
        let data = json!({"run": {"id": 1, "name": "r1", "tags": ["a"], "secret": 2}, "other": 1});
        let got = select(&data, &model.fields, &mut missing);
        assert_eq!(got, json!({"bucket": {"id": 1, "name": "r1", "tags": ["a"]}}));
        assert!(missing.is_empty());
    }

    #[test]
    fn unknown_objects_are_reported_and_unknown_scalars_are_null() {
        let op = parse("{ run { id newField sweeps { edges { node { id } } } } }", None, &Map::new()).unwrap();
        let mut missing = vec![];
        let got = select(&json!({"id": 1}), &op.fields[0].fields, &mut missing);
        assert_eq!(got, json!({"id": 1, "newField": null, "sweeps": null}));
        assert_eq!(missing, ["sweeps"]);
    }

    #[test]
    fn picks_the_named_operation() {
        let q = "query A { a } mutation B { b }";
        assert_eq!(parse(q, Some("B"), &Map::new()).unwrap().fields[0].name, "b");
        assert!(parse(q, Some("C"), &Map::new()).is_err());
    }

    #[test]
    fn hostile_requests_fail_quickly() {
        let deep = "{a".repeat(5000);
        let loops = "query { ...F } fragment F on X { ...F }";
        let bomb = (0..30).fold("query { ...F0 } fragment F30 on X { a }".to_owned(), |s, i| {
            format!("{s} fragment F{i} on X {{ ...F{n} ...F{n} }}", n = i + 1)
        });
        let list = format!("{{ a(b: {}) }}", "[".repeat(5000));
        for bad in [
            &deep,
            loops,
            &bomb,
            &list,
            "",
            "{",
            "{ a(",
            "{ a(b: \"\\q\") }",
            "\"",
            "\"\"\"",
            "{ é }",
            "query ($",
            "{a:}",
            "...",
            "subscription { a }",
        ] {
            assert!(parse(bad, None, &Map::new()).is_err(), "{:.40}", bad);
        }
    }
}
