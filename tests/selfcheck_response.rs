//! Wire regressions for the controller's synchronous `/health` client.

use service_controller::health::run_self_health_check;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::thread;
use std::time::{Duration, Instant};

fn check(parts: &[&[u8]], delay: Duration) -> Result<(), String> {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::scope(|scope| {
        scope.spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            conn.set_nodelay(true).unwrap();
            conn.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut request = BufReader::new(&conn);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            assert_eq!(line, "GET /health HTTP/1.1\r\n");
            loop {
                line.clear();
                if request.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
            }
            for (i, part) in parts.iter().enumerate() {
                if i > 0 && !delay.is_zero() {
                    thread::sleep(delay);
                }
                if conn.write_all(part).is_err() {
                    break; // Client may close once the 13-byte status prefix is decided.
                }
            }
        });
        run_self_health_check(port)
    })
}

#[test]
fn parses_split_binary_error_and_truncated_status_lines() {
    let split_delay = Duration::from_millis(50);

    // Split 200 status across writes
    check(
        &[b"HTTP/1.1 ", b"200 OK\r\nContent-Length: 0\r\n\r\n"],
        split_delay,
    )
    .unwrap();

    // HTTP/1.0 200 with non-UTF-8 binary body
    check(
        &[b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\n\xfe\xff"],
        Duration::ZERO,
    )
    .unwrap();

    // Split 503 status fails with status detail
    let err_503 = check(
        &[
            b"HTTP/1.1 ",
            b"503 Unavailable\r\nContent-Length: 0\r\n\r\n",
        ],
        split_delay,
    )
    .unwrap_err();
    assert!(err_503.contains("503"), "{err_503}");

    // Truncated status line before EOF fails cleanly
    let err_eof = check(&[b"HTTP/1.1 "], Duration::ZERO).unwrap_err();
    assert!(err_eof.contains("incomplete HTTP status"), "{err_eof}");
}

#[test]
fn trickle_response_enforces_shared_read_deadline() {
    // Drip 1 byte every 500 ms (~6 s total) so a per-read 2 s timeout would succeed,
    // whereas a shared 2 s monotonic deadline fails promptly.
    let bytes: Vec<&[u8]> = b"HTTP/1.1 200 ".chunks(1).collect();
    let started = Instant::now();
    let result = check(&bytes, Duration::from_millis(500));
    let elapsed = started.elapsed();

    assert!(result.is_err(), "trickle response must time out");
    assert!(
        elapsed < Duration::from_secs(4),
        "shared 2s deadline exceeded: {elapsed:?}"
    );
}
