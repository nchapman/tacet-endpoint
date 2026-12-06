//! Public CLI contracts, exercised through the built binary without playing to hardware.

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use openhome_client::OpenHomeDevice;

const BINARY: &str = env!("CARGO_BIN_EXE_tacet-endpoint");
const TIMEOUT: Duration = Duration::from_secs(10);

struct Process(Child);

impl Process {
    fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "CLI did not exit in time");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn run(args: &[&str]) -> Output {
    let mut child = Process(
        Command::new(BINARY)
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let stderr = child.0.stderr.take().unwrap();
    let stdout = thread::spawn(move || std::io::read_to_string(stdout).unwrap().into_bytes());
    let stderr = thread::spawn(move || std::io::read_to_string(stderr).unwrap().into_bytes());
    Output {
        status: child.wait(),
        stdout: stdout.join().unwrap(),
        stderr: stderr.join().unwrap(),
    }
}

#[test]
fn help_version_and_device_listing() {
    let help = run(&["--help"]);
    assert!(help.status.success(), "{help:?}");
    assert!(String::from_utf8_lossy(&help.stderr).contains("-serve"));

    let version = run(&["-version"]);
    assert!(version.status.success(), "{version:?}");
    let text = String::from_utf8_lossy(&version.stdout);
    assert!(
        text.trim()
            .strip_prefix("tacet-endpoint ")
            .is_some_and(|v| !v.is_empty())
    );

    let devices = run(&["--list-devices"]);
    assert!(devices.status.success(), "{devices:?}");
    assert!(
        String::from_utf8_lossy(&devices.stdout)
            .lines()
            .any(|l| l.split_whitespace().next() == Some("null"))
    );
}

#[test]
fn invalid_invocations_report_the_problem() {
    let cases: &[(&[&str], &str)] = &[
        (&[], "Usage:"),
        (&["--unknown-option"], "unknown-option"),
        (&["-device"], "requires a value"),
        (&["--volume=101"], "volume"),
        (&["-volume", "loud"], "volume"),
        (&["-list-devices", "track.wav"], "cannot be combined"),
        (
            &["-serve", "127.0.0.1:0", "track.wav"],
            "cannot be combined",
        ),
        (&["--no-sender"], "require -serve"),
        (&["--advertise-host=192.168.1.5"], "require -serve"),
        (&["--songcast-channel=1"], "require -serve"),
        (
            &["--advertise-host=not-an-ip", "-serve", "127.0.0.1:0"],
            "advertise-host",
        ),
        (
            &["--advertise-host=0.0.0.0", "-serve", "127.0.0.1:0"],
            "advertise-host",
        ),
        (
            &["--songcast-interface=999.1.1.1", "-serve", "127.0.0.1:0"],
            "songcast-interface",
        ),
        (
            &["--songcast-channel=65536", "-serve", "127.0.0.1:0"],
            "songcast-channel",
        ),
        (
            &["--songcast-channel=abc", "-serve", "127.0.0.1:0"],
            "songcast-channel",
        ),
        (
            &["-device", "unknown-output", "track.wav"],
            "unknown-output",
        ),
        (&["-serve", "127.0.0.1:invalid"], "port"),
    ];
    for &(args, diagnostic) in cases {
        let output = run(args);
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{args:?}: {output:?}"
        );
    }
}

#[test]
fn plays_a_local_wav_to_the_null_device() {
    // A millisecond of silence: mono PCM16 at 8000 Hz, 16 bytes of data.
    let path = std::env::temp_dir().join(format!("tacet-cli-{}.wav", std::process::id()));
    let mut file = std::fs::File::create_new(&path).unwrap();
    file.write_all(b"RIFF\x34\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x40\x1f\0\0\x80\x3e\0\0\x02\0\x10\0data\x10\0\0\0").unwrap();
    file.write_all(&[0; 16]).unwrap();
    drop(file);

    let output = run(&["-device", "null", path.to_str().unwrap()]);
    std::fs::remove_file(path).unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("playing"),
        "{output:?}"
    );
}

#[tokio::test]
async fn serve_announces_a_reachable_configured_endpoint() {
    let mut child = Process(
        Command::new(BINARY)
            .args([
                "--serve=127.0.0.1:0",
                "-device",
                "null",
                "-controller",
                "127.0.0.1",
                "--no-ssdp",
                "-no-sender",
                "--name=CLI Endpoint",
                "-room",
                "Test Room",
                "--volume=42",
            ])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Some(url) = line.strip_prefix("TACET_OPENHOME_URL=") {
                let _ = tx.send(url.to_owned());
            }
        }
    });
    let url = rx.recv_timeout(TIMEOUT).expect("missing startup URL");
    assert!(
        url.starts_with("http://127.0.0.1:") && url.ends_with("/description.xml"),
        "{url}"
    );
    tokio::time::timeout(TIMEOUT, async {
        let dev = OpenHomeDevice::connect(url).await.unwrap();
        let product = dev.product().unwrap().product().await.unwrap();
        assert_eq!(product.name, "CLI Endpoint");
        assert_eq!(product.room, "Test Room");
        assert_eq!(dev.volume().unwrap().volume().await.unwrap(), 42);
        assert!(dev.sender().is_err());
    })
    .await
    .expect("advertised endpoint did not respond");

    #[cfg(unix)]
    {
        let sent = Command::new("kill")
            .arg("-TERM")
            .arg(child.0.id().to_string())
            .status()
            .unwrap();
        assert!(sent.success());
        assert!(child.wait().success(), "SIGTERM should shut down cleanly");
    }
}
