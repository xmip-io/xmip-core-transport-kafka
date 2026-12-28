# xmip-core-transport-kafka

Kafka transport: Apache Kafka's protocol over the Transmission Control Protocol (TCP), port 9092 by custom, as it stands since message format 2 — Metadata v1, Produce v3 by an idempotent producer, Fetch v10, consumer groups, and record batches with their CRC-32C, compressed or not. The oldest broker it reads from is Kafka 2.1, and the oldest whose consumer groups it joins is Kafka 2.2. One record is one Stream, the topic, partition and offset beside it. A Receive Location fetches one partition on from its cursor, or, in a consumer group, the partitions the group gives it; a Send Location produces to a topic. The address names the bootstrap broker. Both speak Xmip's Transport Layer Security (TLS) with a client certificate, and the Simple Authentication and Security Layer (SASL) by PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512. The crate's `Session` is one broker's worth of protocol for one connection over logs kept in memory, the far end of its tests and loopback. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

## Security

Every connection to a broker is secured as its Location's settings say (`security::Security`), Kafka's four security protocols chosen by two of them: `tls` (PLAINTEXT or SSL) and `sasl` (SASL_PLAINTEXT or SASL_SSL) (ADR-0033, amendment 2026-12-04).

- **TLS is Xmip's own** ([xmip-core-library-tls](https://github.com/xmip-io/xmip-core-library-tls), the `tls` feature, which the service links): the hybrid key exchange X25519MLKEM768 first, the broker's certificate checked against the system's trust store for its host or `tls_name`, no session resumed. Where the identity handed holds a certificate — a Party's `mutual-tls` identity, or Xmip's own — it is read as each connection is made and presented when the broker asks (`tls::ClientSettings::presenting`), by the `mutual-tls` module's presenter, which the service links wherever it links kafka or redpanda (ADR-0019, amendment 2026-12-05). Without the feature, `tls = true` is refused in words.
- **SASL logs in by PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512**: `SaslHandshake` v1, then `SaslAuthenticate` v1 for each message (Kafka Improvement Proposals, KIP-43 and KIP-152).
  - What each message says is its mechanism's module: [xmip-core-authenticate-password](https://github.com/xmip-io/xmip-core-authenticate-password) for PLAIN and [xmip-core-authenticate-scram](https://github.com/xmip-io/xmip-core-authenticate-scram) for the Salted Challenge Response Authentication Mechanism (SCRAM). The build hands them in, and Kafka reaches them through the capability's presenting trait (`transport::Presented::exchange`). Kafka frames the messages and links no mechanism (ADR-0068; the owner, 2026-12-04: *Each authentication should be in its module aka repo*).
  - The identity presented is the one going out in the mechanism the `sasl` setting names (`Configured::FRAMES`, SASL and a TLS client certificate; ADR-0019 clause 3). That is the Location's own `secret`, in the form the `sasl` setting names (`Configured::own`), or its Party's identity. It is read at each login and kept no longer. The user is the identity's value or the `user` setting.
  - The presenter is told whether TLS protects the connection, and PLAIN's refuses it in the clear to any machine but this one.
  - A broker that answers a session lifetime is logged in again on the same connection at 85 per cent of it (KIP-368), counted on the node's clock.
- **The far end takes both.** A `Session` accepted through the node's guard (`Session::guarded`, `transport::Guard`) answers in TLS, and keeps what the handshake proved of the client under the names the identity gates read.
  - A `Session` handed an `Admission` logs its client in through the `authenticate::admit::Admit` it is handed: the mechanisms' inward sides behind the identity gates, built where they are linked. It opens each login on the channel it answers over, and never verifies a password itself.
  - Before the login, only `ApiVersions` and the login are answered; anything else closes the connection.
  - A refused login is answered in words, then closed.
  - A session past its lifetime closes at its next request, and a client logs in again as the user it logged in as.

Every refusal is said in words:

- PLAIN in the clear to another machine, by its presenter;
- a mechanism the broker does not offer, naming the ones it does;
- a listener that logs no client in by SASL;
- a refused login;
- a broker that did not prove it knows the password;
- a TLS handshake that a PLAINTEXT listener or an untrusted certificate fails;
- a broker that closed before answering, naming the protocol the Location connects by;
- an identity the Location cannot log in with, as the node starts.

Not spoken yet, waiting for the owner (open problem 278): GSSAPI (Kerberos), OAUTHBEARER (with a token of OAuth 2.0's `client_credentials` grant), and `AWS_MSK_IAM` (Amazon MSK, signed by Signature Version 4, which xmip-core-authenticate-aws-sigv4 holds).

This crate's tests prove Kafka's framing with a stand-in mechanism both ways (`tests/security/stand_in.rs`; ADR-0068). The test that logs in by the real SCRAM through the real identity gates belongs where concrete technologies meet, not here.

## Sending

A Send Location produces to the topic its `topic` setting names, on the broker its address names: it sends to the empty target (`Configured::own_target`, `transport::destination::OWN`), which `transport::destination::on_server` reads as that topic. A target naming another still wins — `invoices`, or `kafka://host:9092/invoices`, read by `net::Target` in [xmip-core-library-net](https://github.com/xmip-io/xmip-core-library-net) (ADR-0064, amendment 2026-11-10). It produces on a connection kept per broker the address or target names (`transport::Pool`), to the Location's `partition`, followed to the broker that leads it: that broker's Metadata says which. Where the leader is another since, the broker refuses the record, the send fails as retryable, and the next attempt asks again.

Every produce asks for `acks=-1` (`client::ALL_IN_SYNC_REPLICAS`): the broker answers once every in-sync replica has the record, how many at least being the topic's `min.insync.replicas`. Xmip acknowledges only what is durable, so there is no setting for it.

A record tried again is appended once (`producing`): each connection has a producer id of its own (`InitProducerId` v0, KIP-98) and numbers what it produces, and the stamp of a keyed attempt whose answer was lost is kept, so that the same record goes out under it again, whichever broker leads by then. The latest 1,024 such stamps are kept, in memory, as every Kafka producer keeps its own: a send another node or a restarted one tries again is a new producer's, and its key is what a consumer recognizes it by. A broker before Kafka 3.0 gives a producer id only to a user with `IDEMPOTENT_WRITE` on the cluster; where it does not, the send is refused in words, and `idempotent = false` produces without one.

## Receiving

A Receive Location fetches on a connection found and connected on its first receive and kept: the leader the bootstrap broker names for the configured partition. A missing leader is retryable. A failed connection leaves the pool so the next attempt refreshes metadata. Produce is never replayed by the pool after a lost reply. The offset it reads from is the transport's cursor. A connection the broker closed is replaced, and the leader asked again. An arrival's origin carries what the fetch knew: `kafka://broker/orders/0?offset=41`.

Each record is handed up once (`reading::Reading`). A Fetch answers whole record batches, so it may return records below the offset asked for; those are skipped. The next receive fetches past what was handed up, not from the cursor, since the runtime asks a waiting Location again while what it handed up is still in its receive cycle; a failed record, or one dropped untold, moves that mark back, so it and those after it are fetched again. Each acknowledgement moves the cursor from where the record before it ended, so the gaps a compacted topic leaves are crossed, as are a transaction's markers, which are no producer's records. It reads what is committed (`read_committed`): a record of an open transaction waits for the transaction's end, and an aborted transaction's records are left out.

Where the broker no longer keeps the offset asked for, because its retention deleted it, the Location goes on from the oldest record kept, in a group or not. That one receive fails as retryable, naming the first and last offset missed and the offset it goes on from, and the runtime audits it: nothing is skipped without a word. An offset past the end of its partition, as on a topic deleted and created again, stops the Location in words, since no record there can be told from one received before; a Location of another name, or in another group, starts anew.

A stop ends a fetch, a join and a wait for a reply at once (`Transport::stop_waiting`).

A batch its producer compressed with gzip, Snappy, LZ4 or zstd is decompressed as it is read (`compression`); one that comes to more than 100 MiB is refused. What Xmip produces is uncompressed, and stamped with the node's clock, which a broker's retention goes by.

## Consumer groups

A Receive Location naming a `group` is a member of it (`group`). The group's coordinator shares the topic's partitions among the members, by the `range` assignor every Kafka client offers, so Xmip's nodes share a group with each other and with any other consumer. Each broker that leads one of the member's partitions has a connection and a thread that fetches from it, and a receive takes whichever answers first. `partition` and `offset` are refused beside `group`.

- **Where the group stands is the broker's to keep.** Each receive first commits what was acknowledged since the last, and so does the end of the transport, which then leaves the group. The Ledger keeps no position for it. What was received and not committed is read again, and the Ledger knows it by its topic, partition and offset.
- **A partition the group never committed is read from the oldest record it still keeps.**
- **A member says it is there as it receives**, every 3 seconds. One silent for 45 seconds, a node that went or one carrying a Message for longer, loses its partitions to the others and joins again at its next receive.
- **A member with no partition says so**: the group has more members than the topic has partitions. Its receive fails as retryable, and is asked again.
- **A member takes its name before it joins** (`JoinGroup` v4, KIP-394), and a stop during a join gives that name back, so the others do not wait for a member that is gone.

## Acknowledgement

A fetched record is acknowledged after the runtime's whole receive cycle, not as it is fetched: `Accepted` moves the cursor past the record, and only where the cursor stands at it, so it advances contiguously (`transport::contiguous::Contiguous`); `Refused` moves it the same way, since a log has no place to reject a record into and the current reader skips a refused record (the runtime audited the refusal); `Failed` leaves the cursor, and the failed record and those after it are fetched again — at least once, never a skip. The configured offset starts a Location with no checkpoint; without one it starts at the oldest record the partition keeps.

## The deduplication key

A keyed send (the key `Transport::send_from` is handed, `Outgoing::key`) carries the Journey's identifier as the record's key, the same on every attempt on one Journey; the partition stays the Location's. A broker tells a record produced again within one producer's session only, so the key is what a consumer recognizes a repeat by, and what a compacted topic keeps one record of. An unkeyed `send` writes a null key.

## Every technology speaking Kafka

A technology that speaks Kafka on the wire has this transport for its own: `KafkaTransport::speaking_as` builds one for it and `KafkaTransport::configured_as` reads its Location's settings, both given its `Technology` — the name it answers to and writes its origins under, the package its refusals speak in, its schemes, and whether a send's target may name a broker bare (`Naming`). Sending, receiving, acknowledging, security and the loopback are then this crate's, written once; the redpanda technology holds one speaking as Redpanda and adds only its Admin API's check before a receive.

## Record headers, and the event capability's wire events

A record carries its headers — the v2 record format's count, then each key
and value behind its length — written by `records::encode_batch` from an
`Entry` and read back into `Record::headers` by `decode_batches`.
`Client::produce_entry` produces one with its headers, and a
`Session` keeps them in its log (`Session::log`) and can refuse produces
with a broker error (`Session::refusing`), as a far end shows a producer a
leader that moved.

On them rides the event capability (ADR-0065 clause 3):
`event_wire::EventWire` implements
[xmip-core-event](https://github.com/xmip-io/xmip-core-event)'s `Wire`,
and the Kafka protocol binding's rules are here, `event_wire::KafkaEventRules`
(ADR-0065, amendment 2026-11-14): `ce_` headers, matched exactly. The wire
answers them (`Wire::rules`), the event crate writes either mode over
them, once, and the wire produces what was written as one record — the
body its value, the `ce_` attributes and `content-type` its headers —
acknowledged by all in-sync replicas before it counts: at least once, the resilience
guards deciding each attempt. The identity presented for a Party is its
topic, the `client.id` it produces under, and the `Security` its
connections take, as a Location's do (`Topic::secured_by`): TLS with the
Party's certificate, a SASL login with its password.
The connections to each Party are the capability's `Pool`, kept between
events. `event_wire::carried`
is the read side: a record a receiving Xmip fetched, as `KafkaEventRules`
reads a `WireEvent` from. The module's timing program, `tests/measured`, holds
publish to far-end receipt round by round beside a plain wake, the fastest
of five (`xcore::latency::Rounds`): under a millisecond beyond its two
wakes, and this process's processor time across it under a millisecond
beyond the plain wake's.

## The declaration

`src/declaration.rs` declares the settings and the scheme `kafka`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration).

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `topic` | both | required | the topic fetched from, and produced to where a target names none |
| `partition` | both | optional | the partition fetched and produced to; 0 if absent |
| `offset` | receive | optional | where fetching starts; the oldest record the partition keeps if absent |
| `group` | receive | optional | the consumer group to receive in; the one partition if absent |
| `idempotent` | send | true | whether a broker appends a record tried again once |
| `timeout` | both | optional | the wait on a stalled broker; unbounded if absent |
| `tls` | both | false | whether every broker connection is Xmip's TLS |
| `tls_name` | both | optional | the name a broker's certificate must carry |
| `sasl` | both | optional | the SASL mechanism: PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512 |
| `user` | both | optional | the user PLAIN and SCRAM log in as |
| `scram_iterations` | both | 1000000 | the most iterations a broker may ask a SCRAM password to be hashed with |

What the transport reads is said once for every technology speaking Kafka on the wire — `declaration::TOPIC`, `PARTITION`, `OFFSET`, `GROUP`, `IDEMPOTENT` and `TIMEOUT`, and the five that secure a connection, `declaration::SECURITY` — and the redpanda technology's declaration takes them from here.

## Not built

Transactions, and compressing what is produced.

## Verification

`tests/brokers` runs against a real broker and is ignored until asked for: `cargo test --all-features --test brokers -- --ignored`, with `XMIP_KAFKA=host:port`. `XMIP_KAFKA_COMPRESSED` names topics holding compressed batches, and `XMIP_KAFKA_TLS=host:port` with `XMIP_KAFKA_CA=file` a listener in TLS.

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.

## Recovery

Without a `group`, Xmip reads one record at a time for this ordered source. The Ledger commits
the next read position with the Message and its source receipt. A replacement
node restores that position for the same cluster, Receive Port, Location and
broker coordinates. Failed publications leave it unchanged. A refusal advances
only the live reader and can recur after restart until a later publication.
Standalone transport calls keep their own in-memory cursor.
