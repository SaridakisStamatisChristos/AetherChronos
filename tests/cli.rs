use std::{
    io::Write,
    process::{Command, Stdio},
};
#[test]
fn cli_transfer_and_strict_errors() {
    let p = std::env::temp_dir().join(format!(
        "chronos-cli-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let q = p.with_extension("export");
    let copy = p.with_extension("restore");
    let run = |script: &str| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_aetherchronos"))
            .arg(&p)
            .arg("--strict")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(script.as_bytes())
            .unwrap();
        child.wait_with_output().unwrap()
    };
    let result = run(&format!(
        "PUT 7 'hello'\n.export 1 {}\n.restore {}\n.verify\n.quit\n",
        q.display(),
        copy.display()
    ));
    assert!(result.status.success(), "{:?}", result);
    assert!(run("INVALID COMMAND\n").status.code().unwrap() != 0);
    let result = run(&format!(".import main {}\nGET 7\n", q.display()));
    assert!(result.status.success(), "{:?}", result);
    for x in [p, q, copy] {
        std::fs::remove_file(x).unwrap();
    }
}
