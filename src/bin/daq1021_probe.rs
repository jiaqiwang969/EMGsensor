use std::io::{Read, Result as IoResult};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

const HEADER_LEN: usize = 26;

fn read_exact(stream: &mut TcpStream, buf: &mut [u8]) -> IoResult<()> {
    let mut read = 0;
    while read < buf.len() {
        let n = stream.read(&mut buf[read..])?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "stream closed",
            ));
        }
        read += n;
    }
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let matches = clap::Command::new("daq1021-probe")
        .about("Quick TCP probe for the 1021 driver stream")
        .arg(
            clap::Arg::new("host")
                .long("host")
                .default_value("192.168.3.102")
                .help("1021 driver IP address"),
        )
        .arg(
            clap::Arg::new("port")
                .long("port")
                .value_parser(clap::value_parser!(u16))
                .default_value("6969")
                .help("TCP port (default 6969)"),
        )
        .arg(
            clap::Arg::new("timeout")
                .long("timeout")
                .value_parser(clap::value_parser!(u64))
                .default_value("10")
                .help("Connect timeout in seconds"),
        )
        .get_matches();

    let host = matches.get_one::<String>("host").unwrap();
    let port = *matches.get_one::<u16>("port").unwrap();
    let timeout_secs = *matches.get_one::<u64>("timeout").unwrap();

    let target = format!("{host}:{port}");
    let mut addrs = target
        .to_socket_addrs()
        .map_err(|err| anyhow::anyhow!("resolve {target} failed: {err}"))?;
    let addr: SocketAddr = addrs
        .next()
        .ok_or_else(|| anyhow::anyhow!("no socket address resolved for {target}"))?;

    println!("Connecting to {addr} with {timeout_secs}s timeout...");
    let mut stream =
        TcpStream::connect_timeout(&addr, Duration::from_secs(timeout_secs)).map_err(|err| {
            anyhow::anyhow!("connect to {addr} failed: {err} (check network / device power)")
        })?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .map_err(|err| anyhow::anyhow!("set_read_timeout failed: {err}"))?;

    println!("Connected. Waiting for first frame header ({HEADER_LEN} bytes)...");
    let mut header = [0u8; HEADER_LEN];
    read_exact(&mut stream, &mut header)
        .map_err(|err| anyhow::anyhow!("read header failed: {err}"))?;

    let data_len = u32::from_le_bytes(header[17..21].try_into().unwrap());
    println!("Header received. data_len={data_len} bytes");

    if data_len == 0 {
        println!("Warning: data_len is 0; device may not be streaming data yet.");
        return Ok(());
    }

    let mut payload = vec![0u8; data_len as usize];
    read_exact(&mut stream, &mut payload)
        .map_err(|err| anyhow::anyhow!("read payload ({data_len} bytes) failed: {err}"))?;

    println!(
        "Payload read successfully ({} bytes). First 16 bytes: {:02x?}",
        payload.len(),
        &payload[..payload.len().min(16)]
    );

    Ok(())
}
