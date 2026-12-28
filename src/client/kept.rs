//! A client kept between two uses: whether it may be used again, and what
//! ends a wait on it.

use net::reads::Reads;
use transport::Subscribed;
use transport::error::{Result, classify};
use transport::pool::{Pooled, alive};

use super::Client;

impl Pooled for Client {
    /// While every answer came whole and the broker has not closed it.
    fn usable(&mut self) -> bool {
        !self.spent && alive(&self.socket)
    }
}

impl Subscribed for Client {
    /// A broker answers a fetch and says nothing unasked.
    fn more(&mut self) -> bool {
        false
    }

    fn reads(&self) -> Result<Reads> {
        Reads::of(&self.socket).map_err(|e| classify("keeping the socket", &e))
    }
}
