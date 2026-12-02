use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{fs, process::Command};

#[cfg(unix)]
#[test]
fn hermetic_curl_hides_secrets_and_url_from_arguments_and_environment() {
    const HELPER: &str = "OUTREACH_TEST_CURL_HELPER";
    const TOKEN: &str = "synthetic-process-boundary-token";
    const URL: &str = "https://graph.microsoft.com/v1.0/synthetic?secret=opaque";
    if let Some(root) = std::env::var_os(HELPER) {
        let root = PathBuf::from(root);
        let mut transport = LiveTransport::new().expect("resolve fake curl");
        assert!(transport.curl.is_absolute());
        // PATH is captured only at construction, never delegated to curl.
        let request = |method: &str, timeout_seconds| HttpRequest {
            method: method.into(),
            url: URL.into(),
            headers: BTreeMap::from([("Authorization".into(), format!("Bearer {TOKEN}"))]),
            body: Some(b"synthetic MIME\0\r\nattachment\xff".repeat(100_000)),
            timeout_seconds,
        };
        for timeout in [30, 60] {
            let response = transport
                .execute(request("POST", timeout))
                .expect("fake response");
            let v = outreach_canon::parse(std::str::from_utf8(&response.body).expect("UTF8"))
                .expect("JSON");
            let args = array(&v["args"]).iter().map(s).collect::<Vec<_>>();
            assert!(!args.iter().any(|a| a.contains(TOKEN) || a.contains(URL)));
            let option = |name| args.iter().position(|a| *a == name).map(|i| args[i + 1]);
            assert_eq!(args[0], "--disable");
            assert_eq!(
                option("--connect-timeout"),
                Some(timeout.to_string().as_str())
            );
            assert_eq!(option("--speed-time"), Some(timeout.to_string().as_str()));
            assert_eq!(option("--speed-limit"), Some("1"));
            assert!(
                option("--max-time")
                    .expect("total cap")
                    .parse::<u64>()
                    .expect("seconds")
                    >= 3600
            );
            assert!(!args.contains(&"--location"));
            let env = v["environment"].as_object().expect("environment");
            assert_eq!(env["https_proxy"], "http://proxy.example.invalid:8080");
            assert_eq!(env["SSL_CERT_FILE"], "/synthetic/ca.pem");
            // CPython/macOS may add locale variables after exec; the command's
            // environment filter itself admits only proxy/CA variables.
            assert!(
                env.keys().all(|k| {
                    [
                        "https_proxy",
                        "NO_PROXY",
                        "SSL_CERT_FILE",
                        "LC_CTYPE",
                        "__CF_USER_TEXT_ENCODING",
                    ]
                    .contains(&k.as_str())
                }),
                "unexpected environment keys: {:?}",
                env.keys().collect::<Vec<_>>()
            );
            assert!(!env.contains_key("OUTREACH_GRAPH_ACCESS_TOKEN"));
            assert!(!env.contains_key("ANOTHER_SECRET"));
            assert!(s(&v["config"]).contains(TOKEN));
            assert!(s(&v["config"]).contains(URL));
            assert!(s(&v["config"]).contains("data-binary = \"@-\""));
            assert!(!s(&v["config"]).contains("synthetic MIME"));
            assert_eq!(
                array(&v["files"]).iter().map(s).collect::<Vec<_>>(),
                ["config"]
            );
            assert_eq!(v["directory_mode"], 0o700);
            assert_eq!(v["config_mode"], 0o600);
            assert_eq!(
                STANDARD.decode(s(&v["body"])).expect("body"),
                request("POST", timeout).body.expect("binary")
            );
            assert!(
                !PathBuf::from(s(&v["config_path"])).exists(),
                "config removed after success"
            );
        }
        for (method, expected) in [
            ("TIMEOUT", TransportError::Timeout),
            ("FAIL", TransportError::Connection),
            ("REDIRECT", TransportError::Redirect),
            ("INVALID", TransportError::Connection),
        ] {
            assert!(matches!(transport.execute(request(method, 30)), Err(e) if e == expected));
            let path = fs::read_to_string(root.join("last-config")).expect("config path");
            assert!(!PathBuf::from(path).exists(), "config removed on {method}");
        }
        fs::remove_file(&transport.curl).expect("remove executable");
        assert!(matches!(
            transport.execute(request("POST", 30)),
            Err(TransportError::Connection)
        ));
        assert!(fs::read_dir(&root).expect("root").all(|p| {
            !p.expect("entry")
                .file_name()
                .to_string_lossy()
                .starts_with("outreach-mail-")
        }));
        return;
    }
    use std::os::unix::fs::PermissionsExt;
    let temp = crate::storage::PrivateDir::new().expect("temp");
    let python = Command::new("python3.12")
        .args(["-c", "import sys; print(sys.executable)"])
        .output()
        .expect("Python");
    assert!(python.status.success());
    let python = std::str::from_utf8(&python.stdout).expect("UTF8").trim();
    let script = format!(
        "#!{python}\n{}",
        r#"import base64, json, os, pathlib, stat, sys
args = sys.argv[1:]
config_path = pathlib.Path(args[args.index('--config') + 1])
pathlib.Path(__file__).with_name('last-config').write_text(str(config_path))
body = sys.stdin.buffer.read()
method = args[args.index('--request') + 1]
if method == 'TIMEOUT': sys.exit(28)
if method == 'FAIL': sys.exit(7)
if method == 'INVALID':
    sys.stdout.write('invalid response')
    sys.exit(0)
status = '302 Found' if method == 'REDIRECT' else '200 OK'
result = dict(args=args, environment=dict(os.environ), config=config_path.read_text(),
              config_path=str(config_path), body=base64.b64encode(body).decode(),
              files=sorted(p.name for p in config_path.parent.iterdir()),
              directory_mode=stat.S_IMODE(config_path.parent.stat().st_mode),
              config_mode=stat.S_IMODE(config_path.stat().st_mode))
sys.stdout.buffer.write(('HTTP/1.1 ' + status + '\r\n\r\n' + json.dumps(result)).encode())
"#
    );
    let curl = temp.path.join("curl");
    fs::write(&curl, script).expect("fake curl");
    fs::set_permissions(&curl, fs::Permissions::from_mode(0o700)).expect("executable");
    let out = Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "graph::live_tests::hermetic_curl_hides_secrets_and_url_from_arguments_and_environment",
            "--nocapture",
        ])
        .env_clear()
        .env(HELPER, &temp.path)
        .env("PATH", &temp.path)
        .env("TMPDIR", &temp.path)
        .env("OUTREACH_GRAPH_ACCESS_TOKEN", TOKEN)
        .env("ANOTHER_SECRET", "synthetic-other-secret")
        .env("https_proxy", "http://proxy.example.invalid:8080")
        .env("NO_PROXY", "example.invalid")
        .env("SSL_CERT_FILE", "/synthetic/ca.pem")
        .output()
        .expect("hermetic test child");
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn curl_environment_allowlist_contains_only_proxy_and_ca_variables() {
    let environment = proxy_ca_environment(
        [
            ("OUTREACH_GRAPH_ACCESS_TOKEN", "synthetic-token"),
            ("LD_PRELOAD", "synthetic-library"),
            ("HOME", "/private-home"),
            ("PATH", "/untrusted"),
            ("HTTPS_PROXY", "proxy"),
            ("CURL_CA_BUNDLE", "ca"),
            ("SSL_CERT_DIR", "ca-dir"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into())),
    );
    assert_eq!(
        environment
            .keys()
            .filter_map(|k| k.to_str())
            .collect::<Vec<_>>(),
        ["CURL_CA_BUNDLE", "HTTPS_PROXY", "SSL_CERT_DIR"]
    );
}
