//! A transport speaking Kafka, built from what a Location declares.

use std::sync::Arc;

use transport::error::{Result, fitting};
use transport::{Configured, destination};
use xcore::settings::{Read, Settings};

use crate::technology::{KAFKA, Technology};
use crate::{KafkaTransport, Security, declaration};

impl Configured for KafkaTransport {
    const SETTINGS: &'static Settings = declaration::SETTINGS;
    const SCHEMES: &'static [&'static str] = declaration::SCHEMES;

    /// The topic setting: the address names only the broker.
    fn own_target(_address: &str) -> &str {
        destination::OWN
    }

    fn timeout_kept(&mut self) -> Option<&mut dyn transport::configured::TimeoutKept> {
        Some(&mut self.timeout)
    }

    fn configured(address: &str, settings: &Read) -> Result<Self> {
        Self::configured_as(&KAFKA, address, settings)
    }

    /// A Party's or Xmip's own certificate in TLS, and whatever a SASL
    /// login presents, by the mechanism its `sasl` names.
    const FRAMES: &'static [transport::Frame] =
        &[transport::Frame::Certificate, transport::Frame::Sasl];

    /// The Location's own secret, in the SASL mechanism its `sasl` names
    /// (`Security::own`).
    fn own(&self) -> Vec<transport::Form> {
        self.security.own()
    }

    /// Kept for every connection, its secrets read as each connects
    /// (`Security::presenting`).
    fn presenting(mut self, presenting: transport::Presenting) -> Result<Self> {
        let security = Arc::unwrap_or_clone(self.security).presenting(presenting)?;
        self.security = Arc::new(security);
        Ok(self)
    }

    /// A session's renewal counted on `clock`, its node's.
    fn timed_by(mut self, clock: &Arc<dyn xcore::Clock>) -> Self {
        self.security = Arc::new(Arc::unwrap_or_clone(self.security).timed_by(clock));
        self
    }
}

impl KafkaTransport {
    /// Speaking as `technology`, at `address`, as a Location's `settings`
    /// say: its topic, partition, offset, group and security, the settings kafka's
    /// declaration says for every technology speaking Kafka. The one
    /// reading of them, for kafka's [`Configured::configured`] and for every
    /// technology whose transport this is.
    ///
    /// # Errors
    /// Where the security settings cannot be met ([`Security::read`]), the
    /// partition is past what Kafka numbers, or a group is named beside a
    /// partition or an offset, which its coordinator says.
    pub fn configured_as(
        technology: &'static Technology,
        address: &str,
        settings: &Read,
    ) -> Result<Self> {
        let security = Security::read(technology.package, settings)?;
        let mut transport =
            Self::speaking_as(technology, address, settings.text("topic")).secured_by(security);
        if let Some(partition) = settings.optional_integer("partition") {
            let partition = fitting(partition, "a partition past what Kafka numbers")?;
            transport = transport.on_partition(partition);
        }
        if let Some(offset) = settings.optional_integer("offset") {
            transport = transport.reading_from(offset);
        }
        if let Some(group) = settings.optional_text("group") {
            if let Some(named) = ["partition", "offset"]
                .into_iter()
                .find(|name| settings.optional_integer(name).is_some())
            {
                return Err(transport.security.refused(format!(
                    "the Location names a \"group\" and a \"{named}\": a group is given its \
                     partitions and keeps where it stands in each, so leave \"{named}\" out"
                )));
            }
            transport = transport.in_group(group);
        }
        if let Some(idempotent) = settings.optional_boolean("idempotent") {
            transport.idempotent = idempotent;
        }
        Ok(transport)
    }
}
