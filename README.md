# xmip-core-transport-kafka

Kafka transport: one record is one Stream, the topic, partition and offset beside it; a Location produces or fetches on from its cursor through a broker, or accepts clients directly; TLS with a client certificate, and SASL PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512, both sides. Message format 2. A technology of [xmip-core-transport](https://github.com/IlleNilsson/xmip-core-transport).

## Security

Every connection to a broker is secured as its Location's settings say (`security::Security`), Kafka's four security protocols chosen by two of them: `tls` (PLAINTEXT or SSL) and `sasl` (SASL_PLAINTEXT or SASL_SSL). Built 2026-12-04 (ADR-0033, amendment 2026-12-04; open problems 277 and 278).

- **TLS is Xmip's own** ([xmip-core-library-tls](https://github.com/IlleNilsson/xmip-core-library-tls), the `tls` feature): the hybrid key exchange X25519MLKEM768 first, the broker's certificate checked against the system's trust store for its host or `tls_name`, no session resumed. Where the identity handed holds a certificate — a Party's `mutual-tls` identity, or Xmip's own — it is read as each connection is made and presented when the broker asks (`tls::ClientSettings::presenting`). Without the feature, `tls = true` is refused in words.
- **SASL logs in by PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512**: `SaslHandshake` v1, then `SaslAuthenticate` v1 for each message (KIP-43, KIP-152).
  - What each message says is its mechanism's module: [xmip-core-authenticate-password](https://github.com/IlleNilsson/xmip-core-authenticate-password) for PLAIN and [xmip-core-authenticate-scram](https://github.com/IlleNilsson/xmip-core-authenticate-scram) for SCRAM. The build hands them in, and Kafka reaches them through the capability's presenting trait (`transport::Presented::exchange`). Kafka frames the messages and links no mechanism (ADR-0068; the owner, 2026-12-04: *Each authentication should be in its module aka repo*).
  - The identity presented is the one going out in the mechanism the `sasl` setting names (`Configured::FRAMES`, SASL and a TLS client certificate; ADR-0019 clause 3). That is the Location's own `secret`, in the form the `sasl` setting names (`Configured::own`), or its Party's identity. It is read at each login and kept no longer. The user is the identity's value or the `user` setting.
  - The presenter is told whether TLS protects the connection, and PLAIN's refuses it in the clear.
  - A broker that answers a session lifetime is logged in again on the same connection at 85 per cent of it (KIP-368), counted on the node's clock.
- **The far end takes both.** A `Session` accepted through the node's guard (`Session::guarded`, `transport::Guard`) answers in TLS, and keeps what the handshake proved of the client under the names the identity gates read.
  - A `Session` handed an `Admission` logs its client in through the `authenticate::admit::Admit` it is handed: the mechanisms' inward sides behind the identity gates, built where they are linked. It opens each login on the channel it answers over, and never verifies a password itself.
  - Before the login, only `ApiVersions` and the login are answered; anything else closes the connection.
  - A refused login is answered in words, then closed.
  - A session past its lifetime closes at its next request, and a client logs in again as the user it logged in as.

Every refusal is said in words:

- PLAIN in the clear, by its presenter;
- a mechanism the broker does not offer, naming the ones it does;
- a listener that logs no client in by SASL;
- a refused login;
- a broker that did not prove it knows the password;
- a TLS handshake that a PLAINTEXT listener or an untrusted certificate fails;
- a broker that closed before answering, naming the protocol the Location connects by;
- an identity the Location cannot log in with, as the node starts.

Not spoken yet, recorded for after the demo of 2026-12-18: GSSAPI (Kerberos), OAUTHBEARER (with an OAuth 2.0 client credentials token), and `AWS_MSK_IAM` (Amazon MSK, signed by Signature Version 4, which xmip-core-authenticate-aws-sigv4 holds). Nor are consumer groups, compression and idempotent producers.

This crate's tests prove Kafka's framing with a stand-in mechanism both ways (`tests/security/stand_in.rs`; ADR-0068). The test that logs in by the real SCRAM through the real identity gates belongs where concrete technologies meet, not here.

A send target is read by `net::Target` in [xmip-core-library-net](https://github.com/IlleNilsson/xmip-core-library-net), the one reading of a URI every technology calls: scheme, authority, path and decoded query. Until 2026-09-28 it was read through the transport capability's `socket::target`, which split it on its first slash and left the query in the path.

A Send Location produces to the topic its `topic` setting names, on the broker its address names: it sends to the empty target (`Configured::own_target`, `transport::destination::OWN`), which `transport::destination::on_server` reads as that topic. A target naming another still wins — `invoices`, or `kafka://host:9092/invoices` (ADR-0064, amendment 2026-11-10).

## Record headers, and the event capability's wire events

A record carries its headers — the v2 record format's count, then each key
and value behind its length — written by `records::encode_batch` from an
`Entry` and read back into `Record::headers` by `decode_batches`; until
2026-09-26 every record was written with none and any it came with were
dropped. `Client::produce_entry` produces one with its headers, and a
`Session` keeps them in its log (`Session::log`) and can refuse produces
with a broker error (`Session::refusing`), as a far end shows a producer a
leader that moved.

On them rides the event capability (ADR-0065 clause 3):
`event_wire::EventWire` implements
[xmip-core-event](https://github.com/IlleNilsson/xmip-core-event)'s `Wire`,
and the Kafka protocol binding's rules are here, `event_wire::KafkaEventRules`
(ADR-0065, amendment 2026-11-14): `ce_` headers, matched exactly. The wire
answers them (`Wire::rules`), the event crate writes either mode over
them, once, and the wire produces what was written as one record — the
body its value, the `ce_` attributes and `content-type` its headers —
acknowledged by all in-sync replicas before it counts: at least once, the resilience
guards deciding each attempt. The identity presented for a Party is its
topic, the `client.id` it produces under, and the `Security` its
connections take, as a Location's do (`Topic::secured_by`): TLS with the
Party's certificate, a SASL login with its password. Until 2026-12-04 the
wire spoke in the clear alone.
The connections to each Party are the capability's `Pool`, kept between
events. `event_wire::carried`
is the read side: a record a receiving Xmip fetched, as `KafkaEventRules`
reads a `WireEvent` from. The module's timing program, `tests/measured`, holds
publish to far-end receipt round by round beside a plain wake, the fastest
of five (`xcore::latency::Rounds`): under a millisecond beyond its two
wakes, and this process's processor time across it under a millisecond
beyond the plain wake's.

A Send Location produces on a connection kept per broker (`transport::Pool`). Until 2026-09-27 every send connected.

Every produce asks for `acks=-1` (`client::ALL_IN_SYNC_REPLICAS`): the broker answers once every in-sync replica has the record, how many at least being the topic's `min.insync.replicas`. Xmip acknowledges only what is durable, so there is no setting for it. Until 2026-11-09 a produce asked the leader alone (`acks=1`), and a leader that failed over before a follower copied the record lost a record Xmip had counted as sent.

A Receive Location fetches on a connection to the partition's leader, found and connected on its first receive and kept; the offset it reads from is the transport's cursor. A connection the broker closed is replaced, and the leader asked again. Until 2026-09-28 every receive asked for metadata and connected. The leader lookup is `Client::to_leader`, the one the redpanda technology calls too.

A fetched record is acknowledged after the runtime's whole receive cycle, not as it is fetched: `Accepted` moves the cursor past the record, and only where the cursor stands at it, so it advances contiguously (`transport::contiguous::Contiguous`); `Refused` moves it the same way, since a log has no place to reject a record into and a refused record is not read again (the runtime audited the refusal); `Failed` leaves the cursor, and the failed record and those after it are fetched again — at least once, never a skip. This crate keeps no consumer group, so the acknowledgement is an in-memory step with no broker round trip, and a Location that starts again reads again from its configured offset. Until 2026-10-02 a fetch moved the cursor past what it fetched.

Each record is handed up once (`reading::Reading`, which the redpanda technology can call too). A Fetch answers whole record batches, so it may return records below the offset asked for; those are skipped. The next receive fetches past what was handed up, not from the cursor, since the runtime asks a waiting Location again while what it handed up is still in its receive cycle; a failed record, or one dropped untold, moves that mark back, so it and those after it are fetched again. Each acknowledgement moves the cursor from where the record before it ended, so the gaps a compacted topic leaves are crossed. Until 2026-11-09 a fetch read from the cursor: records still in their cycle were handed up again, and a batch's records below the offset were handed up, which held the cursor where it stood whenever a receive took no more than those.

## The deduplication key

A keyed send (the key `Transport::send_from` is handed, `Outgoing::key`; built 2026-10-04) carries the Journey's identifier as the record's key, the same on every attempt on one Journey; the partition stays the Location's. A broker appends a record produced again — an idempotent producer's deduplication, not spoken here, holds within one producer session only — so the key is what a consumer recognizes a repeat by, and what a compacted topic keeps one record of. An unkeyed `send` writes a null key.

## The declaration

What a Location of this technology is configured with is two `const`s in its `declaration` module, `src/declaration.rs`, beside the code, which `Configured` reads (ADR-0064, amendment 2026-11-26): `declaration::SETTINGS`, `topic`, `partition`, `offset`, `timeout`, `tls`, `tls_name`, `sasl` and `user`, and `SCHEMES`, `kafka`. The four that secure a connection are `declaration::SECURITY`, said once for every technology speaking Kafka on the wire: the redpanda technology's declaration takes them from here. Built with its `declaration` feature alone (`--no-default-features --features declaration`), the crate is those and nothing more: its code and every crate the code is built on are behind the default feature. So the library the surfaces load carries it without the code, through the gathering crate xmip-core-declaration (open problem 48), and the language server and the desktop suggest and check a Kafka Location's settings though no node in their process loaded the technology. `test/Declaration.Test.ps1` in the estate holds that the declaration builds nothing the transport capability does not.

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`IlleNilsson/.github@v1`.
