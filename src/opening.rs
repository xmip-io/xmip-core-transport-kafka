//! The connections of a [`KafkaTransport`]: to a partition's leader, a
//! group's, and as the far end clients connect to.

use std::net::TcpListener;

use transport::error::Result;
use transport::socket;

use crate::group::Dialing;
use crate::{Client, KafkaTransport, Session};

impl KafkaTransport {
    /// Connect to the partition's leader, asking the bootstrap broker who
    /// that is.
    ///
    /// # Errors
    /// Where no broker could be reached or the topic has no leader.
    pub fn connect(&self) -> Result<Client> {
        let mut client =
            Client::secured(&self.bootstrap, &self.client, self.timeout, &self.security)?;
        client.follow(&self.topic, self.partition, self.timeout)?;
        Ok(client)
    }

    /// What a group's member connects by.
    pub(super) fn dialing(&self) -> Dialing<'_> {
        Dialing {
            technology: self.technology.name,
            bootstrap: &self.bootstrap,
            topic: &self.topic,
            client: &self.client,
            timeout: self.timeout,
            security: &self.security,
        }
    }

    /// Bind as the far end clients connect to, and report the address.
    ///
    /// # Errors
    /// Where the address is taken, malformed, or not permitted.
    pub fn bind(&self) -> Result<(TcpListener, String)> {
        socket::bind_tcp(&self.bootstrap)
    }

    /// Accept one client on an already-bound listener.
    ///
    /// # Errors
    /// Where the connection could not be accepted.
    pub fn accept_one(&self, listener: &TcpListener) -> Result<Session> {
        Session::accept(listener, self.timeout)
    }
}
