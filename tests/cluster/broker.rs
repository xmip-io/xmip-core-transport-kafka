//! A cluster of brokers in this process, as far as a client can tell: each
//! partition led by one broker, which refuses what another leads; a record
//! stamped by its producer appended once; and one consumer group, its
//! members joined, their shares handed on and where it stands kept. What
//! `Session`, one broker's end of one connection, leaves to a broker.

mod group;
mod partition;

use std::collections::BTreeMap;
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::error::{Result, protocol_error};
use xcore::lock::Locked;
use xmip_core_transport_kafka::records::{Entry, encode_batch};
use xmip_core_transport_kafka::wire::{
    API_FETCH, API_FIND_COORDINATOR, API_HEARTBEAT, API_INIT_PRODUCER_ID, API_JOIN_GROUP,
    API_LEAVE_GROUP, API_LIST_OFFSETS, API_METADATA, API_OFFSET_COMMIT, API_OFFSET_FETCH,
    API_PRODUCE, API_SYNC_GROUP, Kafka, KafkaWrite, OFFSET_OUT_OF_RANGE,
    OUT_OF_ORDER_SEQUENCE_NUMBER, read_message, read_request, response,
};

use self::group::Group;
use self::partition::{Partition, answered, one_partition};

pub(crate) const TOPIC: &str = "orders";
const NOT_LEADER: i16 = 6;

#[derive(Default)]
struct State {
    partitions: Vec<Partition>,
    producers: i64,
    /// Produces still to be appended and closed unanswered.
    losing: u32,
    /// Whether fetches are left unanswered, and how many were.
    silent: bool,
    unanswered: u32,
    group: Group,
}

pub(crate) struct Cluster {
    brokers: Vec<String>,
    state: Mutex<State>,
    changed: Condvar,
}

impl Cluster {
    /// `brokers` brokers, and one partition led by each of `leaders`.
    pub(crate) fn of(brokers: usize, leaders: &[usize]) -> Arc<Self> {
        let listeners: Vec<TcpListener> = (0..brokers)
            .map(|_| TcpListener::bind("127.0.0.1:0").expect("a port"))
            .collect();
        let named = |listener: &TcpListener| listener.local_addr().expect("address").to_string();
        let partitions = leaders
            .iter()
            .map(|leader| Partition {
                leader: *leader,
                ..Partition::default()
            })
            .collect();
        let cluster = Arc::new(Self {
            brokers: listeners.iter().map(named).collect(),
            state: Mutex::new(State {
                partitions,
                ..State::default()
            }),
            changed: Condvar::new(),
        });
        for (node, listener) in listeners.into_iter().enumerate() {
            let cluster = Arc::clone(&cluster);
            thread::spawn(move || {
                while let Ok((stream, _)) = transport::socket::accept_tcp(&listener, None) {
                    let cluster = Arc::clone(&cluster);
                    thread::spawn(move || cluster.serve(node, &stream));
                }
            });
        }
        cluster
    }

    /// The broker every client is told of.
    pub(crate) fn bootstrap(&self) -> &str {
        &self.brokers[0]
    }

    pub(crate) fn holding(self: Arc<Self>, partition: usize, values: &[&str]) -> Arc<Self> {
        for value in values {
            self.append(partition, value);
        }
        self
    }

    pub(crate) fn append(&self, partition: usize, value: &str) {
        let values = &mut self.state.locked().partitions[partition].values;
        values.push(value.as_bytes().to_vec());
        self.changed.notify_all();
    }

    /// Let go of `partition`'s values below `offset`, as retention does.
    pub(crate) fn begin(&self, partition: usize, offset: usize) {
        self.state.locked().partitions[partition].begins = offset;
    }

    pub(crate) fn lead(&self, partition: usize, leader: usize) {
        self.state.locked().partitions[partition].leader = leader;
    }

    /// Answer no fetch from now on.
    pub(crate) fn fall_silent(&self) {
        self.state.locked().silent = true;
    }

    /// How many fetches are left unanswered.
    pub(crate) fn unanswered(&self) -> u32 {
        self.state.locked().unanswered
    }

    /// When each batch in `partition` says it was created.
    pub(crate) fn created(&self, partition: usize) -> Vec<i64> {
        self.state.locked().partitions[partition].created.clone()
    }

    /// Append the next produce and close its connection unanswered.
    pub(crate) fn lose_an_answer(&self) {
        self.state.locked().losing += 1;
    }

    /// Forget every member, as a coordinator does that hears nothing.
    pub(crate) fn forget_members(&self) {
        self.state.locked().group.members.clear();
    }

    /// How many members have asked to join and wait for the others.
    pub(crate) fn joining(&self) -> usize {
        self.state.locked().group.joining.len()
    }

    pub(crate) fn members(&self) -> usize {
        self.state.locked().group.members.len()
    }

    /// How often the group's members have all joined.
    pub(crate) fn generation(&self) -> i32 {
        self.state.locked().group.generation
    }

    pub(crate) fn stands(&self) -> BTreeMap<i32, i64> {
        self.state.locked().group.stands.clone()
    }

    pub(crate) fn values(&self, partition: usize) -> Vec<String> {
        let values = self.state.locked().partitions[partition].values.clone();
        values
            .iter()
            .map(|value| String::from_utf8_lossy(value).into_owned())
            .collect()
    }

    fn serve(&self, node: usize, mut stream: &TcpStream) {
        while let Ok(Some(message)) = read_message(&mut stream) {
            let (header, body) = read_request(&message).expect("a request");
            let mut answer = Vec::new();
            let answered = self
                .answer(node, header.api_key, &mut Cursor::new(body), &mut answer)
                .expect("a request as Kafka writes it");
            if !answered {
                return;
            }
            let bytes = response(header.correlation, &answer).expect("framed");
            if stream.write_all(&bytes).is_err() {
                return;
            }
        }
    }

    /// Whether the request is answered.
    fn answer(
        &self,
        node: usize,
        api_key: i16,
        asked: &mut Cursor<'_>,
        answer: &mut Vec<u8>,
    ) -> Result<bool> {
        match api_key {
            API_METADATA => self.metadata(answer)?,
            API_INIT_PRODUCER_ID => {
                let mut state = self.state.locked();
                state.producers += 1;
                answer.i32_be(0).i16_be(0).i64_be(state.producers).i16_be(0);
            }
            API_PRODUCE => return self.produce(node, asked, answer),
            API_FETCH => self.fetch(node, asked, answer)?,
            API_LIST_OFFSETS => {
                asked.i32_be()?;
                let partition = one_partition(asked)?;
                if asked.i64_be()? != -2 {
                    return Err(protocol_error("not the earliest"));
                }
                let begins = self.state.locked().partitions[index(partition)].begins;
                answered(answer, partition)?;
                answer.i16_be(0).i64_be(-1).i64_be(offset(begins));
            }
            API_FIND_COORDINATOR => {
                // The last broker, so that no test passes on the bootstrap's.
                let (host, port) = host_port(self.brokers.last().expect("a broker"));
                answer
                    .i16_be(0)
                    .i32_be(0)
                    .nullable_string(Some(host))?
                    .i32_be(port);
            }
            API_JOIN_GROUP => self.join(asked, answer)?,
            API_SYNC_GROUP => self.sync(asked, answer)?,
            API_HEARTBEAT => {
                asked.nullable_string()?;
                let generation = asked.i32_be()?;
                let member = asked.nullable_string()?.unwrap_or_default();
                let group = &self.state.locked().group;
                answer.i16_be(group.judged(generation, member));
            }
            API_LEAVE_GROUP => {
                asked.nullable_string()?;
                let member = asked.nullable_string()?.unwrap_or_default();
                let mut state = self.state.locked();
                state.group.members.remove(member);
                state.group.joining.remove(member);
                state.group.rebalancing = true;
                state.group.complete();
                drop(state);
                self.changed.notify_all();
                answer.i16_be(0);
            }
            API_OFFSET_COMMIT => self.commit(asked, answer)?,
            API_OFFSET_FETCH => self.committed(asked, answer)?,
            other => return Err(protocol_error(format!("api key {other}"))),
        }
        Ok(true)
    }

    fn metadata(&self, answer: &mut Vec<u8>) -> Result<()> {
        answer.count(self.brokers.len())?;
        for (node, broker) in self.brokers.iter().enumerate() {
            let (host, port) = host_port(broker);
            answer
                .i32_be(number(node))
                .nullable_string(Some(host))?
                .i32_be(port)
                .nullable_string(None)?;
        }
        let state = self.state.locked();
        answer
            .i32_be(0)
            .count(1)?
            .i16_be(0)
            .nullable_string(Some(TOPIC))?
            .i8(0)
            .count(state.partitions.len())?;
        for (at, partition) in state.partitions.iter().enumerate() {
            answer
                .i16_be(0)
                .i32_be(number(at))
                .i32_be(number(partition.leader))
                .count(0)?
                .count(0)?;
        }
        drop(state);
        Ok(())
    }

    fn produce(&self, node: usize, asked: &mut Cursor<'_>, answer: &mut Vec<u8>) -> Result<bool> {
        asked.nullable_string()?;
        asked.skip(6)?; // acks and timeout
        let partition = one_partition(asked)?;
        let batch = asked.nullable_bytes()?.unwrap_or_default();
        // The producer, its epoch and the sequence: bytes 43 to 57.
        let mut stamp = Cursor::new(&batch[43..57]);
        let (producer, _, sequence) = (stamp.i64_be()?, stamp.i16_be()?, stamp.i32_be()?);
        let mut state = self.state.locked();
        let held = &mut state.partitions[index(partition)];
        let mut error = 0;
        if held.leader != node {
            error = NOT_LEADER;
        } else if producer < 0 {
            held.append(batch)?;
        } else {
            let last = held.producers.get(&producer).copied().unwrap_or(-1);
            if sequence == last + 1 {
                held.producers.insert(producer, sequence);
                held.append(batch)?;
            } else if sequence > last {
                error = OUT_OF_ORDER_SEQUENCE_NUMBER;
            }
        }
        if state.losing > 0 {
            state.losing -= 1;
            return Ok(false);
        }
        drop(state);
        self.changed.notify_all();
        answered(answer, partition)?;
        answer.i16_be(error).i64_be(0).i64_be(-1).i32_be(0);
        Ok(true)
    }

    fn fetch(&self, node: usize, asked: &mut Cursor<'_>, answer: &mut Vec<u8>) -> Result<()> {
        // To the topic: the replica, the waits, the sizes and the session.
        asked.skip(25)?;
        asked.count()?;
        asked.nullable_string()?;
        let mut wanted = Vec::new();
        for _ in 0..asked.count()? {
            let partition = asked.i32_be()?;
            asked.i32_be()?;
            wanted.push((partition, place(asked.i64_be()?)));
            asked.skip(12)?;
        }
        let quiet = |state: &mut State| {
            wanted.iter().all(|(partition, from)| {
                let held = &state.partitions[index(*partition)];
                held.leader == node && held.begins <= *from && held.values.len() == *from
            })
        };
        let state = self.waited(quiet);
        answer
            .i32_be(0)
            .i16_be(0)
            .i32_be(0)
            .count(1)?
            .nullable_string(Some(TOPIC))?
            .count(wanted.len())?;
        for (partition, from) in wanted {
            let held = &state.partitions[index(partition)];
            let error = if held.leader != node {
                NOT_LEADER
            } else if from < held.begins || from > held.values.len() {
                OFFSET_OUT_OF_RANGE
            } else {
                0
            };
            let entries: Vec<Entry<'_>> = held
                .values
                .iter()
                .skip(from)
                .map(|value| Entry::new(None, Some(value)))
                .collect();
            let set = if error != 0 || entries.is_empty() {
                Vec::new()
            } else {
                encode_batch(offset(from), &entries)?
            };
            answer.i32_be(partition).i16_be(error);
            answer.i64_be(0).i64_be(0).i64_be(0).count(0)?;
            answer.nullable_bytes(Some(&set))?;
        }
        drop(state);
        Ok(())
    }

    /// What `read` reads once it is `done`.
    fn until<T>(&self, done: impl Fn(&State) -> bool, read: impl Fn(&State) -> T) -> T {
        let waited = self
            .changed
            .wait_while(self.state.locked(), |state| !done(state));
        read(&waited.expect("the lock"))
    }
}

fn host_port(broker: &str) -> (&str, i32) {
    let (host, port) = broker.rsplit_once(':').expect("host:port");
    (host, port.parse().expect("a port"))
}

fn index(number: i32) -> usize {
    usize::try_from(number).expect("not negative")
}

fn place(offset: i64) -> usize {
    usize::try_from(offset).expect("not negative")
}

fn number(index: usize) -> i32 {
    i32::try_from(index).expect("small")
}

fn offset(at: usize) -> i64 {
    i64::try_from(at).expect("small")
}
