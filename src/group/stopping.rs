//! What ends a member's waits as its node stops. A join is answered once
//! every other member has joined too, which one busy with a Message puts
//! off for as long as its session lasts, and a fetch once a record is
//! there; a stop waits for neither (`net::reads`). What a member says as it
//! leaves is not ended: the group hears where it stood.

use std::sync::atomic::{AtomicBool, Ordering};

use net::reads::{Cuts, Reads};
use transport::Subscribed;
use transport::error::{Result, TransportError};

use crate::client::Client;

/// The stop of one member's node, and the waits it ends.
#[derive(Debug, Default)]
pub(super) struct Stopping {
    came: AtomicBool,
    cuts: Cuts,
}

impl Stopping {
    /// The node stops: every wait under way ends, and each after.
    pub(super) fn end(&self) {
        self.came.store(true, Ordering::SeqCst);
        self.cuts.end();
    }

    /// Whether the stop came.
    pub(super) fn came(&self) -> bool {
        self.came.load(Ordering::SeqCst)
    }

    /// `reads`, a connection's, ended with the others.
    pub(super) fn ends(&self, reads: &Reads) {
        self.cuts.take(reads);
    }

    /// `ask`, an answer `client`'s broker may put off: its error where the
    /// stop ended it.
    ///
    /// # Errors
    /// As `ask`, or where the stop came.
    pub(super) fn waited<T>(
        &self,
        client: &mut Client,
        ask: impl FnOnce(&mut Client) -> Result<T>,
    ) -> Result<T> {
        let reads = client.reads()?;
        self.ends(&reads);
        let answered = reads.waited(|| ask(client));
        self.cuts.release(&reads);
        answered.unwrap_or_else(|| Err(stopped()))
    }
}

/// What a wait the stop ended fails with; nobody hears it, since the
/// receive it was for ends with nothing.
pub(super) fn stopped() -> TransportError {
    TransportError::retryable("the node stops")
}
