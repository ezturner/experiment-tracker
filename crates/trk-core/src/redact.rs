//! Removes credentials from configs and commands before they reach the WAL or the catalog.

use serde_json::Value;

pub const MASK: &str = "[redacted]";

/// `MAX_TOKEN_LENGTH` is not a secret, so only whole trailing words count.
fn is_secret_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase().replace('-', "_");
    let mut words = key.rsplit(['_', '.', '/']);
    let (last, before) = (words.next().unwrap_or(""), words.next().unwrap_or(""));
    // Tokenizer settings such as `eos_token` are hyperparameters.
    const VOCAB: [&str; 14] =
        ["eos", "bos", "pad", "unk", "mask", "sep", "cls", "stop", "start", "end", "special", "image", "per", "think"];
    if last == "token" && VOCAB.contains(&before) {
        return false;
    }
    matches!(last, "token" | "secret" | "password" | "passwd" | "apikey" | "credentials" | "bearer")
        || ["api_key", "secret_key", "access_key", "private_key", "access_key_id", "auth_key", "encryption_key"]
            .iter()
            .any(|s| key.ends_with(s))
}

fn is_secret_value(word: &str) -> bool {
    const PREFIXES: [(&str, usize); 12] = [
        ("hf_", 20),
        ("ghp_", 20),
        ("gho_", 20),
        ("ghs_", 20),
        ("github_pat_", 20),
        ("sk-", 20),
        ("AKIA", 20),
        ("ASIA", 20),
        ("xoxb-", 20),
        ("glpat-", 20),
        ("trk_k_", 20),
        ("trk_s_", 20),
    ];
    // Versioned API credentials use a short provider name followed by a version and payload.
    let versioned = word.len() >= 20
        && word.split_once("_v1_").is_some_and(|(issuer, payload)| {
            !issuer.is_empty()
                && issuer.len() <= 12
                && issuer.bytes().all(|b| b.is_ascii_alphabetic())
                && payload.len() >= 11
        });
    versioned || PREFIXES.iter().any(|(p, n)| word.len() >= *n && word.starts_with(p))
}

/// `--api-key`, but also `"--api-key",` in a JSON list and `api_key:` / `+api_key:` in YAML/diffs.
fn names_secret(word: &str) -> bool {
    let bare = word.trim_matches(['"', '\'', ',']);
    match bare
        .strip_prefix("--")
        .or_else(|| bare.strip_suffix(':').map(|k| k.trim_start_matches(['+', '-']).trim_matches(['"', '\''])))
    {
        Some(key) => is_secret_key(key),
        None => bare.eq_ignore_ascii_case("bearer"),
    }
}

/// Masks secrets inside free text such as a command line.
pub fn text(s: &str) -> String {
    let mut mask_next = false;
    s.split_inclusive(char::is_whitespace)
        .map(|piece| {
            let word = piece.trim_end();
            let space = &piece[word.len()..];
            // What YAML puts between a name and its value.
            if mask_next && matches!(word, "" | "-" | "value:") {
                return piece.to_owned();
            }
            if std::mem::take(&mut mask_next) && !word.trim_start_matches(['"', '\'']).starts_with('-') {
                return format!("{MASK}{space}");
            }
            if let Some((key, value)) = word.split_once('=')
                && (is_secret_key(key.trim_start_matches(['-', '+']))
                    || is_secret_value(value.trim_matches(['"', '\'', ','])))
            {
                return format!("{key}={MASK}{space}");
            }
            mask_next = names_secret(word);
            if is_secret_value(word.trim_matches(['"', '\'', ','])) {
                format!("{MASK}{space}")
            } else {
                piece.to_owned()
            }
        })
        .collect()
}

/// Masks secrets in a whole file: JSON by structure, anything else as text (including PEM key blocks).
pub fn document(s: &str) -> String {
    match serde_json::from_str::<Value>(s) {
        Ok(mut v) if v.is_object() || v.is_array() => {
            let old = v.clone();
            json(&mut v);
            if v == old { s.to_owned() } else { format!("{v:#}") }
        }
        _ => {
            let mut lines: Vec<String> = s.split('\n').map(str::to_owned).collect();
            pem_lines(&mut lines);
            text(&lines.join("\n"))
        }
    }
}

/// Masks multi-line PEM private key blocks across a slice of lines (including embedded markers,
/// unified-diff prefixes, and trailing key halves whose `BEGIN` fell in an earlier chunk).
pub fn pem_lines(lines: &mut [String]) {
    let mut in_pem = false;
    for i in 0..lines.len() {
        let is_begin = lines[i].contains("-----BEGIN ") && lines[i].contains("PRIVATE KEY");
        let is_end = lines[i].contains("-----END ") && lines[i].contains("PRIVATE KEY");
        if is_begin {
            lines[i] = MASK.to_owned();
            in_pem = !is_end;
            continue;
        }
        if in_pem {
            lines[i] = MASK.to_owned();
            if is_end {
                in_pem = false;
            }
            continue;
        }
        if is_end {
            // An `END` without a preceding `BEGIN` in this slice means a key split across chunks:
            // mask backwards to the start of the slice so the second half cannot leak.
            for prev in &mut lines[..=i] {
                *prev = MASK.to_owned();
            }
        }
    }
}

/// Masks secrets anywhere in a config, and drops NULs that Postgres cannot store.
pub fn json(v: &mut Value) {
    match v {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_secret_key(k) && matches!(v, Value::String(s) if !s.is_empty()) {
                    *v = Value::String(MASK.into());
                } else {
                    json(v);
                }
            }
            if map.keys().any(|k| k.contains('\0')) {
                *map = std::mem::take(map).into_iter().map(|(k, v)| (k.replace('\0', ""), v)).collect();
            }
        }
        Value::Array(items) => {
            // Arguments such as `["--api-key", "abc"]`.
            let mut mask_next = false;
            for item in items {
                match item {
                    Value::String(s) if mask_next && !s.starts_with('-') => *s = MASK.into(),
                    _ => json(item),
                }
                mask_next = matches!(item, Value::String(s) if s.starts_with("--") && names_secret(s));
            }
        }
        Value::String(s) => {
            if s.contains('\0') {
                *s = s.replace('\0', "");
            }
            let clean = text(s);
            if clean != *s {
                *s = clean;
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn secrets_are_masked_and_hyperparameters_are_not() {
        let mut v = json!({
            "TRAINER_API_KEY": "abc", "hf": {"token": "x"}, "max_token_length": 4096, "eos_token": "</s>",
            "tokens": 5, "note": "use hf_abcdefghijklmnopqrstuv now", "bad\0key": "a\0b", "lr": 3e-4,
        });
        json(&mut v);
        assert_eq!(v["TRAINER_API_KEY"], MASK);
        assert_eq!(v["hf"]["token"], MASK);
        assert_eq!(v["max_token_length"], 4096);
        assert_eq!(v["eos_token"], "</s>");
        assert_eq!(v["note"], format!("use {MASK} now"));
        assert_eq!(v["badkey"], "ab");
        assert_eq!(v["lr"], 3e-4);
    }

    #[test]
    fn masks_versioned_credentials_and_keeps_training_parameters() {
        assert_eq!(text("service_v1_12345678901"), MASK);
        assert_eq!(text("value=cloud_v1_abcdef123456789"), format!("value={MASK}"));
        for value in ["model_v1_small", "model_v1_32", "train/model_v1_validation_accuracy"] {
            assert_eq!(text(value), value);
        }
    }

    #[test]
    fn command_lines_keep_their_shape() {
        assert_eq!(
            text("train.py --lr 3e-4 --api-key abc HF_TOKEN=xyz --steps 5"),
            format!("train.py --lr 3e-4 --api-key {MASK} HF_TOKEN={MASK} --steps 5")
        );
        assert_eq!(text("curl -H 'Authorization: Bearer abc'"), format!("curl -H 'Authorization: Bearer {MASK}"));
    }

    #[test]
    fn secrets_in_uploaded_files_are_masked() {
        let yaml =
            "api_key:\n    value: abc\nlr:\n    value: 1\nargs:\n    - --hf-token\n    - xyz\n    - --steps\n    - 5\n";
        let masked = yaml.replace("abc", MASK).replace("xyz", MASK);
        assert_eq!(document(yaml), masked);
        let v: Value =
            serde_json::from_str(&document(r#"{"args": ["--api-key", "abc", "--lr", "1"], "n": 1}"#)).unwrap();
        assert_eq!(v, json!({"args": ["--api-key", MASK, "--lr", "1"], "n": 1}));
        let plain = "{\"a\":  1}\n";
        assert_eq!(document(plain), plain, "an unaffected file keeps its bytes");
    }
}
