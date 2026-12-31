// Pulls every Rust block out of spec/data-access.md, so the spec's own code is what gets compiled.
fn main() {
    let p = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/data-access.md");
    println!("cargo:rerun-if-changed={p}");
    let (mut on, mut out) = (false, String::new());
    for l in std::fs::read_to_string(p).unwrap().lines() {
        if l == "```rust" {
            on = true
        } else if l == "```" {
            on = false
        } else if on {
            out += l;
            out += "\n"
        }
    }
    std::fs::write(
        format!("{}/spec.rs", std::env::var("OUT_DIR").unwrap()),
        out,
    )
    .unwrap();
}
