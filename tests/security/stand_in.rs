//! A stand-in mechanism, both sides, for the framing Kafka gives a login: a
//! technology's tests never link a mechanism's module (ADR-0068), whose own
//! tests prove what it says, and the real ones meet where the technologies
//! do.
//!
//! It speaks under the names Kafka lists. Under `PLAIN` one message, the
//! user and password, refused on a clear channel as PLAIN's standard
//! refuses it; under `SCRAM-SHA-256` and `SCRAM-SHA-512` three steps, as
//! SCRAM's: the client names its user, answers the far end's nonce with
//! the password, and checks the far end's last word, so a login of more
//! than one message, and a far end that must prove itself, are framed as
//! the real ones are. The far end ([`Gates`]) admits users and their
//! passwords held in memory.

use std::collections::BTreeMap;
use std::sync::Arc;

use authenticate::AuthenticateError;
use authenticate::present::{Identity, Presenter, clear_refused};
use transport::admit::{Admit, Admitting, Answer, Opening};
use transport::secured::Kept;
use transport::{Channel, Exchange, Form, Frame, Presenting, Said, Step};
use xcore::{Mechanism, SecretKind};

/// The nonce the far end answers a client's first message with.
const NONCE: &str = "stand-in";

/// The forms the stand-in presents in: every mechanism Kafka lists.
const FORMS: &[Form] = &[
    Form::new(Frame::Sasl, "SCRAM-SHA-512"),
    Form::new(Frame::Sasl, "SCRAM-SHA-256"),
    Form::new(Frame::Sasl, "PLAIN"),
];

/// The stand-in's outward side.
struct Saying;

impl Presenter for Saying {
    fn mechanism(&self) -> Mechanism {
        transport::stand_in::mechanism()
    }

    fn forms(&self) -> &'static [Form] {
        FORMS
    }

    fn present(
        &self,
        identity: Identity<'_>,
        form: Form,
        channel: &Channel,
    ) -> Result<Box<dyn Exchange>, AuthenticateError> {
        if form.name == "PLAIN" && !channel.is_protected() {
            return Err(clear_refused(&self.mechanism(), form, "RFC 4616 section 5"));
        }
        let password = identity.held(SecretKind::Password, "stand-in")?;
        Ok(Box::new(Proving {
            plain: form.name == "PLAIN",
            user: identity.value.to_string(),
            password: password.to_string(),
            steps: 0,
        }))
    }
}

/// One login, a step at a time.
struct Proving {
    plain: bool,
    user: String,
    password: String,
    steps: usize,
}

impl Exchange for Proving {
    fn step(&mut self, challenge: &[u8]) -> Result<Step, AuthenticateError> {
        self.steps += 1;
        let said = match (self.plain, self.steps) {
            (true, 1) => format!("{}\0{}", self.user, self.password),
            (false, 1) => format!("n={}", self.user),
            (false, 2) if challenge == NONCE.as_bytes() => format!("{NONCE}:{}", self.password),
            (false, 2) => return Err(AuthenticateError::new("the far end sent no nonce")),
            (false, 3) if challenge != format!("signed:{NONCE}").as_bytes() => {
                return Err(AuthenticateError::new(
                    "the far end did not prove it knows the password",
                ));
            }
            _ => return Ok(Step::Done),
        };
        Ok(Step::Send(Said::from(said)))
    }
}

/// The Location's own secret `secret`, read from `kept`, going out by the
/// stand-in in `sasl`, as the build hands it where the Location's `sasl`
/// names that mechanism (`Configured::own`).
pub(crate) fn own(kept: &Arc<Kept>, secret: &str, sasl: &'static str) -> Presenting {
    let presenter: Arc<dyn Presenter> = Arc::new(Saying);
    Presenting::own(
        kept.secured(secret),
        vec![(presenter, Form::new(Frame::Sasl, sasl))],
    )
}

/// The users a far end admits, and the mechanisms it offers.
pub(crate) struct Gates {
    users: BTreeMap<String, String>,
    offered: Vec<&'static str>,
}

impl Gates {
    /// Admitting `user` with `password`, by every mechanism in `offered`.
    pub(crate) fn admitting(user: &str, password: &str, offered: &[&'static str]) -> Self {
        Self {
            users: BTreeMap::from([(user.to_string(), password.to_string())]),
            offered: offered.to_vec(),
        }
    }
}

impl Admit for Gates {
    fn mechanisms(&self) -> Vec<String> {
        self.offered.iter().map(ToString::to_string).collect()
    }

    fn exchange(&self, mechanism: &str, _opening: &Opening<'_>) -> Option<Box<dyn Admitting>> {
        self.offered.contains(&mechanism).then(|| {
            Box::new(Checking {
                plain: mechanism == "PLAIN",
                users: self.users.clone(),
                user: None,
            }) as Box<dyn Admitting>
        })
    }
}

/// One client's login at the far end.
struct Checking {
    plain: bool,
    users: BTreeMap<String, String>,
    /// The user the client named, once it did.
    user: Option<String>,
}

impl Admitting for Checking {
    fn step(&mut self, response: &[u8]) -> Answer {
        let said = String::from_utf8_lossy(response).into_owned();
        if self.plain {
            let (user, password) = said.split_once('\0').unwrap_or_default();
            return self.checked(user, password);
        }
        match self.user.take() {
            None => match said.strip_prefix("n=") {
                Some(user) => {
                    self.user = Some(user.to_string());
                    Answer::Challenge(NONCE.as_bytes().to_vec())
                }
                None => Answer::Refused("the first message names no user".to_string()),
            },
            Some(user) => {
                let password = said.strip_prefix(&format!("{NONCE}:")).unwrap_or_default();
                match self.checked(&user, password) {
                    Answer::Admitted { user, .. } => Answer::Admitted {
                        user,
                        last: format!("signed:{NONCE}").into_bytes(),
                    },
                    refused => refused,
                }
            }
        }
    }
}

impl Checking {
    /// Admitted where `password` is `user`'s.
    fn checked(&self, user: &str, password: &str) -> Answer {
        if self.users.get(user).is_some_and(|held| held == password) {
            Answer::Admitted {
                user: user.to_string(),
                last: Vec::new(),
            }
        } else if self.plain {
            Answer::Refused(format!("the password is not {user}'s"))
        } else {
            Answer::Refused(format!("the proof is not {user}'s"))
        }
    }
}
