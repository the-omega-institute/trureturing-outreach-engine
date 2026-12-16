//! Read only committed blobs. No checkout, filters, archive attributes or working files.
use base64::{Engine, engine::general_purpose::STANDARD};
use outreach_canon::{Value, canonical, sha256};
use outreach_core::{
    array,
    inputs_bundle::{self as bundle, CAP, Result},
    object, s, string,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Read, Seek, Write},
    path::Path,
    process::Command,
};

type Files = BTreeMap<String, (u32, Vec<u8>)>;

fn git(root: &str) -> Command {
    let mut cmd = Command::new("git");
    cmd.current_dir(root)
        .env("GIT_NO_LAZY_FETCH", "1")
        .arg("--no-replace-objects");
    cmd
}

fn reserve(left: &mut usize, size: usize) -> Result<()> {
    *left = left
        .checked_sub(512 + size.next_multiple_of(512))
        .ok_or("over-cap")?;
    Ok(())
}

struct Blob {
    member: String,
    mode: u32,
    size: usize,
    oid: String,
}

fn batch<'a>(root: &str, ids: impl Iterator<Item = &'a str>) -> Result<Vec<u8>> {
    let mut batch = tempfile::tempfile().map_err(|_| "git-batch")?;
    for oid in ids {
        writeln!(batch, "{oid}").map_err(|_| "git-batch")?;
    }
    batch.rewind().map_err(|_| "git-batch")?;
    let output = git(root)
        .args(["cat-file", "--batch"])
        .stdin(batch)
        .output()
        .map_err(|_| "git-batch")?;
    if !output.status.success() {
        return Err("git-batch");
    }
    Ok(output.stdout)
}

fn source(
    r: &Value,
    pin: &str,
    files: &mut Files,
    left: &mut usize,
    omissions: &mut Vec<&'static str>,
) -> Result<(Value, Vec<Blob>)> {
    let root = s(&r["roots"][pin]);
    let revision = s(&r["pins"][pin]);
    if revision.len() != 40 || !revision.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("revision");
    }
    let commit = git(root)
        .args(["cat-file", "commit", revision])
        .output()
        .map_err(|_| "git-commit")?;
    if !commit.status.success() {
        return Err(if pin == "source_revision" {
            "source-unavailable"
        } else {
            "git-commit"
        });
    }
    let tree_sha = commit
        .stdout
        .split(|b| *b == b'\n')
        .next()
        .and_then(|line| line.strip_prefix(b"tree "))
        .and_then(|sha| std::str::from_utf8(sha).ok())
        .filter(|sha| sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or("git-commit")?;
    let mut blobs = object([]);
    let mut required: BTreeSet<_> = array(&r["paths"][pin]).iter().map(s).collect();
    let mut cmd = git(root);
    cmd.args(["ls-tree", "-rltz", tree_sha, "--"]);
    let rules = array(&r["rules"][pin]);
    let mut scopes = required.clone();
    scopes.extend(rules.iter().map(|rule| s(&rule[0])));
    cmd.args(&scopes);
    let tree = cmd.output().map_err(|_| "git-tree")?;
    if !tree.status.success() {
        return Err(if pin == "source_revision" {
            "source-unavailable"
        } else {
            "git-tree"
        });
    }
    let mut entries = vec![];
    let mut trees = BTreeSet::from([tree_sha]);
    for record in tree.stdout.split(|b| *b == 0).filter(|v| !v.is_empty()) {
        let (info, path) = std::str::from_utf8(record)
            .map_err(|_| "git-path")?
            .split_once('\t')
            .ok_or("git-tree")?;
        if info.starts_with("040000 tree ") {
            let dir = format!("{path}/");
            // Prove the required ancestors, direct-child listings and entire recursive scopes.
            if scopes.iter().any(|scope| scope.starts_with(&dir))
                || rules
                    .iter()
                    .any(|rule| rule[1] == "" && dir.starts_with(s(&rule[0])))
            {
                trees.insert(info.split_whitespace().nth(2).ok_or("git-tree")?);
            }
            continue;
        }
        if !required.remove(path)
            && !rules.iter().any(|rule| {
                let Some(name) = path.strip_prefix(s(&rule[0])) else {
                    return false;
                };
                rule[1] == ""
                    || (!name.contains('/')
                        && name.ends_with(s(&rule[1]))
                        && !array(&rule[2])
                            .iter()
                            .any(|prefix| name.starts_with(s(prefix))))
            })
        {
            continue;
        }
        if path
            .split('/')
            .any(|p| matches!(p, "" | "." | ".." | ".git"))
            || path.contains('\\')
        {
            return Err("git-path");
        }
        let mut fields = info.split_whitespace();
        let git_mode = fields.next().ok_or("git-mode")?;
        let mode = match git_mode {
            "100644" => 0o644,
            "100755" => 0o755,
            "120000" => 0o120000,
            _ => return Err("git-mode"),
        };
        if fields.next() != Some("blob") {
            return Err("git-type");
        }
        let oid = fields.next().ok_or("git-oid")?;
        let size = fields
            .next()
            .and_then(|n| n.parse::<usize>().ok())
            .ok_or("git-size")?;
        blobs[path] = object([
            ("sha", string(oid)),
            ("mode", string(git_mode)),
            ("size", size.into()),
        ]);
        let member = format!("{pin}/{path}");
        if bundle::ustar_path(&member).is_none() {
            omissions.push("tar-path");
        } else if mode == 0o120000 && size > 100 {
            omissions.push("tar-link");
        } else {
            entries.push(Blob {
                member,
                mode,
                size,
                oid: oid.to_owned(),
            });
        }
    }
    if !required.is_empty() {
        return Err("missing-path");
    }
    let repo = object([
        ("commit", string(revision)),
        ("tree", string(tree_sha)),
        ("blobs", blobs),
    ]);
    reserve(left, commit.stdout.len())?;
    files.insert(
        format!("objects/{pin}/commit"),
        (0o644, commit.stdout.clone()),
    );
    let output = batch(root, trees.iter().copied())?;
    let mut raw = output.as_slice();
    for oid in trees {
        let header = raw
            .strip_prefix(format!("{oid} tree ").as_bytes())
            .ok_or("git-tree")?;
        let end = header.iter().position(|&b| b == b'\n').ok_or("git-tree")?;
        let size = std::str::from_utf8(&header[..end])
            .ok()
            .and_then(|n| n.parse().ok())
            .filter(|n| *n <= CAP)
            .ok_or("over-cap")?;
        reserve(left, size)?;
        let (bytes, rest) = header[end + 1..].split_at_checked(size).ok_or("git-tree")?;
        raw = rest.strip_prefix(b"\n").ok_or("git-tree")?;
        files.insert(format!("objects/{pin}/{oid}"), (0o644, bytes.to_vec()));
    }
    Ok((repo, entries))
}

fn read_blobs(root: &str, entries: Vec<Blob>, files: &mut Files) -> Result<()> {
    let output = batch(root, entries.iter().map(|b| b.oid.as_str()))?;
    let mut raw = output.as_slice();
    for Blob {
        member,
        mode,
        size,
        oid,
    } in entries
    {
        raw = raw
            .strip_prefix(format!("{oid} blob {size}\n").as_bytes())
            .ok_or("git-blob")?;
        let (bytes, rest) = raw.split_at_checked(size).ok_or("git-blob")?;
        raw = rest.strip_prefix(b"\n").ok_or("git-blob")?;
        if files.insert(member, (mode, bytes.to_vec())).is_some() {
            return Err("duplicate");
        }
    }
    Ok(())
}

/// POSIX ustar, no extended records, owner names or variable timestamps.
fn append(out: &mut Vec<u8>, path: &str, mode: u32, bytes: &[u8]) -> Result<()> {
    let (prefix, name) = bundle::ustar_path(path).ok_or("tar-path")?;
    let mut h = [0u8; 512];
    h[..name.len()].copy_from_slice(name.as_bytes());
    h[345..345 + prefix.len()].copy_from_slice(prefix.as_bytes());
    let (permissions, data) = match mode {
        0o120000 if bytes.len() <= 100 && !bytes.contains(&0) => {
            h[156] = b'2';
            h[157..157 + bytes.len()].copy_from_slice(bytes);
            (0o777, &[][..])
        }
        0o644 | 0o755 => {
            h[156] = b'0';
            (mode, bytes)
        }
        _ => return Err("tar-entry"),
    };
    h[100..107].copy_from_slice(format!("{permissions:07o}").as_bytes());
    h[108..124].copy_from_slice(b"0000000\x000000000\0");
    h[124..135].copy_from_slice(format!("{:011o}", data.len()).as_bytes());
    h[136..147].fill(b'0');
    h[148..156].fill(b' ');
    h[257..265].copy_from_slice(b"ustar\x0000");
    let sum: u32 = h.iter().map(|&x| u32::from(x)).sum();
    h[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
    out.extend_from_slice(&h);
    out.extend_from_slice(data);
    out.resize(out.len().next_multiple_of(512), 0);
    Ok(())
}

fn build(r: &Value) -> Result<Value> {
    let mut files = Files::new();
    let mut left = CAP - 1024;
    let mut repos = object([]);
    let mut omissions = vec![];
    let mut sources = vec![];
    for pin in ["source_revision", "policy_revision"] {
        if pin == "policy_revision" && !r["pins"][pin].is_string() {
            continue;
        }
        let (repo, entries) = source(r, pin, &mut files, &mut left, &mut omissions)?;
        repos[pin] = repo;
        sources.push((pin, entries));
    }
    let mut manifest = object([("repositories", repos), ("assets", Value::Array(vec![]))]);
    let base = canonical(&manifest).map_err(|_| "manifest")?;
    // Keep the proof and full manifest even when some blobs need individual repair.
    let mut space = left;
    reserve(&mut space, base.len())?;
    let initial = space;
    for (pin, mut entries) in sources {
        entries.retain(|b| {
            let size = if b.mode == 0o120000 { 0 } else { b.size };
            if size > CAP || reserve(&mut space, size).is_err() {
                omissions.push("over-cap");
                return false;
            }
            true
        });
        if r["operation"] == "build" && !entries.is_empty() {
            read_blobs(s(&r["roots"][pin]), entries, &mut files)?;
        }
    }
    left -= initial - space;
    let assets = bundle::assets(
        &r["inputs"],
        s(&r["repo"]),
        left,
        base.len(),
        &mut omissions,
    )?;
    let assets = bundle::replay_assets(&r["previous"], assets)?;
    if r["operation"] == "plan" {
        return Ok(object([
            ("assets", assets.into()),
            ("reserve_seconds", bundle::BUILD_AND_POST_SECONDS.into()),
        ]));
    }
    let mut bytes = Vec::new();
    let mut count = files.len() + 1;
    let mut included = Vec::new();
    for (path, (mode, data)) in files {
        append(&mut bytes, &path, mode, &data)?;
    }
    let folder = Path::new(s(&r["folder"]));
    for (i, a) in assets.into_iter().enumerate() {
        let size = a["bytes"].as_u64().ok_or("asset-size")?;
        let mut data = Vec::new();
        let path = folder.join(i.to_string()).join(s(&a["name"]));
        let member = s(&a["path"]);
        if std::fs::File::open(path)
            .and_then(|f| f.take(size + 1).read_to_end(&mut data))
            .is_err()
        {
            continue;
        }
        if data.len() as u64 != size || sha256(&data) != a["sha256"] {
            omissions.push("asset-digest");
            continue;
        }
        append(&mut bytes, member, 0o644, &data)?;
        included.push(a);
        count += 1;
    }
    manifest["assets"] = included.into();
    let json = canonical(&manifest).map_err(|_| "manifest")?;
    append(&mut bytes, "manifest.json", 0o644, json.as_bytes())?;
    bytes.resize(bytes.len() + 1024, 0);
    let state = bundle::intent(
        r,
        &bytes,
        count,
        json.as_bytes(),
        array(&manifest["assets"]),
    )?;
    let body = object([
        ("directory", false.into()),
        ("path", state["path"].clone()),
        ("expected_sha256", state["sha256"].clone()),
        ("content_base64", string(STANDARD.encode(bytes))),
    ]);
    Ok(object([
        ("omissions", omissions.into()),
        ("state", state),
        ("body", body),
        (
            "endpoint",
            string(format!("/api/v1/agents/{}/files", s(&r["agent"]))),
        ),
    ]))
}

pub fn request(r: &Value) -> Value {
    let previous = &r["previous"];
    let result = match s(&r["operation"]) {
        "plan" | "build" => build(r),
        "receipt" => {
            return bundle::receipt(
                previous,
                r["http"].as_u64().unwrap_or_default(),
                s(&r["code"]),
                &r["view"],
            );
        }
        _ => Err("unknown-operation"),
    };
    result.unwrap_or_else(|reason| object([("state", bundle::skip(previous, reason))]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ustar_layout() {
        let mut bytes = vec![];
        let prefix = "x".repeat(155);
        let name = "y".repeat(100);
        append(&mut bytes, &format!("{prefix}/{name}"), 0o755, b"abc").unwrap();
        assert_eq!(bytes.len(), 1024);
        assert_eq!(&bytes[..100], name.as_bytes());
        assert_eq!(&bytes[345..500], prefix.as_bytes());
        assert_eq!(&bytes[257..265], b"ustar\x0000");
        assert_eq!(&bytes[100..107], b"0000755");
        assert_eq!(&bytes[124..135], b"00000000003");
        assert_eq!(bytes[156], b'0');
        assert_eq!(&bytes[512..515], b"abc");
        assert!(bytes[515..].iter().all(|&b| b == 0));
        append(&mut bytes, "link", 0o120000, b"target").unwrap();
        assert_eq!(bytes.len(), 1536);
        assert_eq!(&bytes[1024 + 156..1024 + 163], b"2target");
        assert!(append(&mut bytes, "bad", 0o120000, &[1; 101]).is_err());
        assert!(append(&mut bytes, &"x".repeat(101), 0o644, b"").is_err());
    }
}
