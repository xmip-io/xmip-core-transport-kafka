//! What lies beneath a session's connection.

use std::net::{SocketAddr, TcpStream};

use transport::error::{Result, classify};

/// What lies beneath a session's connection: the socket it closes, the
/// client's address and its own.
pub(super) struct Beneath {
    pub(super) socket: TcpStream,
    pub(super) peer: SocketAddr,
    pub(super) local: String,
}

/// What lies beneath `stream`, a connection accepted from `peer`.
///
/// # Errors
/// Where the socket could not be cloned or its address read: a client that
/// already hung up.
pub(super) fn beneath(stream: &TcpStream, peer: SocketAddr) -> Result<Beneath> {
    let socket = stream
        .try_clone()
        .map_err(|e| classify("cloning the connection", &e))?;
    let local = stream
        .local_addr()
        .map_err(|e| classify("reading the local address", &e))?
        .to_string();
    Ok(Beneath {
        socket,
        peer,
        local,
    })
}
