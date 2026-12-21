//! Simulated TCP partition while reading an OM frame.
//!
//! A client writes a complete frame, the server reads it, then turmoil drops
//! the link. The next `read_frame` must fail instead of returning a truncated
//! payload.

use om_wire::{encode, read_frame, types, write_frame, Header, MAGIC};
use serde_json::json;

fn ping() -> Header {
    Header {
        type_: types::PING.into(),
        request_id: 1,
        correlation: None,
        broker_err: None,
        body: Some(json!({})),
    }
}

#[test]
fn partitioned_read_fails_after_link_drop() {
    let mut sim = turmoil::Builder::new().build();
    sim.host("server", || async {
        let listener = turmoil::net::TcpListener::bind("0.0.0.0:9000").await?;
        let (mut sock, _) = listener.accept().await?;
        let fr = read_frame(&mut sock).await?;
        assert_eq!(fr.header.type_, types::PING);
        // Hold the socket until the client partition drops the connection.
        let err = read_frame(&mut sock).await;
        assert!(err.is_err(), "read after partition must fail");
        Ok(())
    });
    sim.client("client", async {
        let mut sock = turmoil::net::TcpStream::connect("server:9000").await?;
        write_frame(&mut sock, &ping(), b"ok").await?;
        // Give the server time to consume the first frame, then drop the path.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        turmoil::partition("client", "server");
        let buf = encode(&ping(), b"late")?;
        let _ = sock.writable().await;
        let _ = sock.try_write(&buf);
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn encode_starts_with_wire_magic() {
    let buf = encode(&ping(), b"").unwrap();
    assert_eq!(u16::from_be_bytes([buf[0], buf[1]]), MAGIC);
}
