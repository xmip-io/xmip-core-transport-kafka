//! What a test asks a real broker that Xmip never does: a transaction, a
//! record produced twice, records deleted.

use std::io::Write;
use std::net::TcpStream;

use codec::crc::CRC_32_ISCSI;
use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use xmip_core_transport_kafka::Client;
use xmip_core_transport_kafka::records::{Entry, Stamp, put_batch};
use xmip_core_transport_kafka::wire::{
    API_FIND_COORDINATOR, API_INIT_PRODUCER_ID, API_PRODUCE, Kafka, KafkaWrite, read_message,
    request,
};

use super::{TIMEOUT, bootstrap, now};

const API_DELETE_RECORDS: i16 = 21;
const API_ADD_PARTITIONS_TO_TXN: i16 = 24;
const API_END_TXN: i16 = 26;

/// A connection to a partition's leader, and one to the coordinator of a
/// transaction once one is begun.
pub(crate) struct Raw {
    leader: TcpStream,
    coordinator: Option<TcpStream>,
}

fn connected(address: &str) -> TcpStream {
    transport::socket::connect_tcp(address, Some(TIMEOUT)).expect("connected")
}

fn ask(mut stream: &TcpStream, (key, version): (i16, i16), body: &[u8]) -> Vec<u8> {
    let message = request(key, version, 1, "test", body).expect("framed");
    stream.write_all(&message).expect("asked");
    let answer = read_message(&mut stream).expect("answered");
    answer.expect("not closed").split_off(4)
}

/// A stamped batch of one record, within its producer's transaction.
pub(crate) fn transactional(stamp: Stamp, value: &[u8]) -> Vec<u8> {
    let mut batch = Vec::new();
    put_batch(
        &mut batch,
        0,
        &[Entry::new(None, Some(value))],
        stamp,
        now(),
    )
    .expect("written");
    batch[22] |= 0x10;
    let crc = CRC_32_ISCSI.checksum(&batch[21..]);
    batch[17..21].copy_from_slice(&crc.to_be_bytes());
    batch
}

impl Raw {
    pub(crate) fn leading(topic: &str, partition: i32) -> Self {
        let mut client = Client::connect(&bootstrap(), "test", Some(TIMEOUT)).expect("connected");
        let known = client.metadata(topic).expect("known");
        Self {
            leader: connected(known.leader(topic, partition).expect("led")),
            coordinator: None,
        }
    }

    fn coordinator(&self) -> &TcpStream {
        self.coordinator.as_ref().unwrap_or(&self.leader)
    }

    /// A producer id, the transaction `id`'s where one is named.
    pub(crate) fn producer(&mut self, id: Option<&str>) -> Stamp {
        loop {
            if let Some(id) = id {
                let mut body = Vec::new();
                body.nullable_string(Some(id)).expect("short").i8(1);
                let answer = ask(&self.leader, (API_FIND_COORDINATOR, 1), &body);
                let mut answer = Cursor::new(&answer);
                answer.i32_be().expect("throttle");
                let found = answer.i16_be().expect("error") == 0;
                answer.nullable_string().expect("words");
                answer.i32_be().expect("node");
                let host = answer.nullable_string().expect("host").unwrap_or_default();
                let port = answer.i32_be().expect("port");
                self.coordinator = found.then(|| connected(&format!("{host}:{port}")));
            }
            let mut body = Vec::new();
            body.nullable_string(id).expect("short").i32_be(60_000);
            let answer = ask(self.coordinator(), (API_INIT_PRODUCER_ID, 0), &body);
            let mut answer = Cursor::new(&answer);
            answer.i32_be().expect("throttle");
            if answer.i16_be().expect("error") == 0 {
                return Stamp {
                    producer: answer.i64_be().expect("producer"),
                    epoch: answer.i16_be().expect("epoch"),
                    sequence: 0,
                };
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
    }

    /// The error a produce of `batch` is answered.
    pub(crate) fn produce(
        &self,
        id: Option<&str>,
        topic: &str,
        partition: i32,
        batch: &[u8],
    ) -> i16 {
        let mut body = Vec::new();
        body.nullable_string(id)
            .expect("short")
            .i16_be(-1)
            .i32_be(10_000);
        one(&mut body, topic).i32_be(partition);
        body.nullable_bytes(Some(batch)).expect("short");
        let answer = ask(&self.leader, (API_PRODUCE, 3), &body);
        partitions_error(&mut Cursor::new(&answer))
    }

    /// Begin the transaction `id` on `partition`, once the one before it has
    /// ended.
    pub(crate) fn begin(&self, id: &str, stamp: Stamp, topic: &str, partition: i32) {
        loop {
            let mut body = Vec::new();
            body.nullable_string(Some(id))
                .expect("short")
                .i64_be(stamp.producer)
                .i16_be(stamp.epoch);
            one(&mut body, topic).i32_be(partition);
            let answer = ask(self.coordinator(), (API_ADD_PARTITIONS_TO_TXN, 0), &body);
            let mut answer = Cursor::new(&answer);
            answer.i32_be().expect("throttle");
            match partitions_error(&mut answer) {
                0 => return,
                51 => std::thread::sleep(std::time::Duration::from_millis(50)),
                other => panic!("the transaction does not begin: {other}"),
            }
        }
    }

    /// Commit or abort it.
    pub(crate) fn end(&self, id: &str, stamp: Stamp, commits: bool) {
        let mut body = Vec::new();
        body.nullable_string(Some(id))
            .expect("short")
            .i64_be(stamp.producer)
            .i16_be(stamp.epoch)
            .i8(i8::from(commits));
        let answer = ask(self.coordinator(), (API_END_TXN, 0), &body);
        assert_eq!(answer[4..6], [0, 0], "the transaction ends");
    }

    /// Delete the partition's records below `offset`, as retention does.
    pub(crate) fn delete_before(&self, topic: &str, partition: i32, offset: i64) {
        let mut body = Vec::new();
        one(&mut body, topic)
            .i32_be(partition)
            .i64_be(offset)
            .i32_be(10_000);
        let answer = ask(&self.leader, (API_DELETE_RECORDS, 0), &body);
        let mut answer = Cursor::new(&answer);
        answer.skip(4).expect("throttle");
        answer.count().expect("topics");
        answer.nullable_string().expect("topic");
        answer.count().expect("partitions");
        answer.skip(12).expect("partition and low watermark");
        assert_eq!(answer.i16_be().expect("error"), 0, "deleted");
    }
}

/// One topic, and one partition of it to follow.
fn one<'a>(body: &'a mut Vec<u8>, topic: &str) -> &'a mut Vec<u8> {
    body.count(1)
        .expect("few")
        .nullable_string(Some(topic))
        .expect("short")
        .count(1)
        .expect("few")
}

/// The error of the one partition of the one topic answered.
fn partitions_error(answer: &mut Cursor<'_>) -> i16 {
    answer.count().expect("topics");
    answer.nullable_string().expect("topic");
    answer.count().expect("partitions");
    answer.i32_be().expect("partition");
    answer.i16_be().expect("error")
}
