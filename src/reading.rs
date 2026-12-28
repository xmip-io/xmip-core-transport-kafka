//! A partition as a Receive Location reads it: the cursor its records'
//! acknowledgements move, and the mark of what it has handed up.
//!
//! A Fetch answers whole record batches, so it may return records below the
//! offset asked for; a compacted topic leaves gaps between offsets; and the
//! runtime asks a waiting Location again the moment its receive returns,
//! while what it handed up is still in its receive cycle. So a fetch reads
//! from the mark, not the cursor, and skips every record below it: a record
//! is handed up once per acknowledgement. Each record's acknowledgement
//! moves the cursor from where the record before it ended to past the
//! record, only where the cursor stands there ([`Contiguous`]), so a gap is
//! crossed and the cursor never passes a record not acknowledged. What holds
//! no record to hand up — a transaction's marker, an aborted one's records,
//! a batch compaction emptied — is
//! crossed with the record before it, or alone. A failed
//! record, or one dropped untold, moves the mark back to where it began, so
//! it and every record after it are fetched again: at least once, never a
//! skip. The cursor lives in memory: a Location that starts again reads
//! again from its configured offset, every record not acknowledged among
//! what it reads.

use core::mem::DropGuard;
use std::sync::{Arc, Mutex};

use transport::contiguous::Contiguous;
use transport::error::{Result, protocol_error};
use transport::{Acknowledgement, Arrived, Headers, Verdict};
use xcore::lock::Locked;

use crate::records::Fetched;

/// The cursor and the mark of one partition; a clone shares both.
#[derive(Clone, Debug)]
pub struct Reading {
    /// Past the last record acknowledged in order.
    cursor: Contiguous<i64>,
    /// Past the last record handed up and not failed: where the next fetch
    /// reads from.
    mark: Arc<Mutex<i64>>,
}

impl Reading {
    /// Cursor and mark at `at`.
    #[must_use]
    pub fn new(at: i64) -> Self {
        Self {
            cursor: Contiguous::new(at),
            mark: Arc::new(Mutex::new(at)),
        }
    }

    /// Stand cursor and mark at `at`: where a Location starts reading.
    pub fn set(&self, at: i64) {
        self.cursor.set(at);
        *self.mark.locked() = at;
    }

    /// Past the last record acknowledged in order.
    #[must_use]
    pub fn cursor(&self) -> i64 {
        self.cursor.at()
    }

    /// The offset the next fetch reads from.
    #[must_use]
    pub fn next(&self) -> i64 {
        *self.mark.locked()
    }

    /// What a fetch from `from` returned, handed up: no record below `from`
    /// or below one already handed, at most `most`, each with its origin
    /// `{origin}?offset=N` and its acknowledgement. The mark moves past the
    /// last one handed, and past what follows it holding no record, where it
    /// still stands at `from`.
    ///
    /// # Errors
    /// A record at the last offset an `INT64` holds: nothing is read past
    /// it, and none is handed up.
    pub fn hand_up(
        &self,
        from: i64,
        fetched: Fetched,
        most: usize,
        origin: &str,
    ) -> Result<Vec<Arrived>> {
        let mut before = from;
        let mut arrived = Vec::with_capacity(fetched.records.len().min(most));
        let mut records = fetched.records.into_iter().peekable();
        while arrived.len() < most
            && let Some(record) = records.next()
        {
            let offset = record.offset;
            if offset < before {
                continue;
            }
            let after = offset.checked_add(1).ok_or_else(|| {
                protocol_error(format!(
                    "a record at offset {offset}, the last an INT64 holds: nothing is read past it"
                ))
            })?;
            let after = match records.peek() {
                Some(_) => after,
                None => after.max(fetched.next),
            };
            arrived.push(
                Arrived::whole(
                    format!("{origin}?offset={offset}"),
                    record.value.unwrap_or_default(),
                    self.acknowledgement(before, after),
                )
                .detected()
                .with_position(after.to_string())
                .with_record(&["kafka", origin, &offset.to_string()])
                .with_headers(Headers::of("kafka").octets(record.headers)),
            );
            before = after;
        }
        if arrived.is_empty()
            && records.peek().is_none()
            && fetched.next > from
            && self.cursor.advance(&from, fetched.next)
        {
            before = fetched.next;
        }
        let mut mark = self.mark.locked();
        if *mark == from {
            *mark = before;
        }
        drop(mark);
        Ok(arrived)
    }

    /// Cross what the partition no longer holds, from `from` to `to`: only
    /// where every record handed up before it is acknowledged, and say
    /// whether it was crossed.
    pub(crate) fn skip(&self, from: i64, to: i64) -> bool {
        let crossed = self.cursor.advance(&from, to);
        if crossed {
            *self.mark.locked() = to;
        }
        crossed
    }

    /// The acknowledgement of the record from `before` to `after`: told, it
    /// moves the cursor or the mark ([`Reading::told`]); dropped untold, the
    /// record is fetched again, as a failed one is.
    fn acknowledgement(&self, before: i64, after: i64) -> Acknowledgement {
        let untold = DropGuard::new(self.clone(), move |reading: Self| reading.rewind(before));
        Acknowledgement::deferred(move |verdict| {
            DropGuard::dismiss(untold).told(verdict, before, after);
            Ok(())
        })
    }

    /// `Accepted` and `Refused` — a log has no place to reject a record
    /// into — move the cursor from `before` past the record to `after`;
    /// `Failed` fetches it again.
    fn told(&self, verdict: Verdict, before: i64, after: i64) {
        if verdict == Verdict::Failed {
            self.rewind(before);
        } else {
            self.cursor.advance(&before, after);
        }
    }

    /// Move the mark back to `to`, where it stands past it.
    fn rewind(&self, to: i64) {
        let mut mark = self.mark.locked();
        *mark = (*mark).min(to);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::records::Record;
    use transport::Refusal;

    fn log(offsets: &[i64]) -> Fetched {
        let records = offsets
            .iter()
            .map(|&offset| Record {
                offset,
                key: None,
                value: Some(offset.to_string().into_bytes()),
                headers: Vec::new(),
            })
            .collect();
        Fetched { records, next: 0 }
    }

    fn offsets(arrived: &[Arrived]) -> Vec<String> {
        arrived
            .iter()
            .map(|one| one.origin_uri.rsplit('=').next().unwrap_or("").to_string())
            .collect()
    }

    /// What a fetch from `from` returning the records at `offsets` hands up,
    /// at most `most`.
    fn handed(reading: &Reading, from: i64, offsets: &[i64], most: usize) -> Vec<Arrived> {
        reading
            .hand_up(from, log(offsets), most, "kafka://b/t/0")
            .expect("handed up")
    }

    #[test]
    fn records_below_the_offset_asked_for_are_skipped() {
        let reading = Reading::new(2);
        let arrived = handed(&reading, 2, &[0, 1, 2, 3], 10);
        assert_eq!(offsets(&arrived), ["2", "3"]);
        assert_eq!((reading.cursor(), reading.next()), (2, 4));
    }

    #[test]
    fn a_batch_taken_in_part_reaches_every_record_in_order() {
        let reading = Reading::new(0);
        let batch = [0, 1, 2, 3, 4];
        let mut seen = Vec::new();
        while reading.cursor() < 5 {
            let from = reading.next();
            for one in handed(&reading, from, &batch, 2) {
                seen.push(one.taken().expect("taken").bytes);
            }
        }
        let expected: Vec<Vec<u8>> = batch.iter().map(|o| o.to_string().into_bytes()).collect();
        assert_eq!(seen, expected, "each once, in order");
    }

    #[test]
    fn a_record_in_its_cycle_is_not_handed_up_again() {
        let reading = Reading::new(0);
        let first = handed(&reading, 0, &[0, 1], 10);
        let again = handed(&reading, reading.next(), &[], 10);
        assert!(
            again.is_empty(),
            "the next fetch reads past what is in flight"
        );
        assert_eq!(reading.next(), 2);
        drop(again);
        for one in first {
            one.taken().expect("taken");
        }
        assert_eq!(reading.cursor(), 2);
    }

    #[test]
    fn a_failed_record_and_those_after_it_are_fetched_again() {
        let reading = Reading::new(0);
        let mut arrived = handed(&reading, 0, &[0, 1, 2], 10).into_iter();
        arrived.next().expect("0").taken().expect("taken");
        arrived.next().expect("1").failed().expect("told");
        assert_eq!((reading.cursor(), reading.next()), (1, 1));
        arrived.next().expect("2").taken().expect("taken");
        assert_eq!(reading.cursor(), 1, "never a skip past the failed record");
        let again = handed(&reading, 1, &[0, 1, 2], 10);
        assert_eq!(offsets(&again), ["1", "2"]);
    }

    #[test]
    fn a_record_dropped_untold_is_fetched_again() {
        let reading = Reading::new(0);
        drop(handed(&reading, 0, &[0, 1], 10));
        assert_eq!((reading.cursor(), reading.next()), (0, 0));
    }

    #[test]
    fn the_cursor_crosses_the_gaps_a_compacted_topic_leaves() {
        let reading = Reading::new(3);
        let mut arrived = handed(&reading, 3, &[5, 8], 10).into_iter();
        arrived.next().expect("5").taken().expect("taken");
        assert_eq!(reading.cursor(), 6);
        arrived
            .next()
            .expect("8")
            .refused(Refusal::Unacceptable)
            .expect("told");
        assert_eq!((reading.cursor(), reading.next()), (9, 9));
    }

    #[test]
    fn what_holds_no_record_is_crossed_with_the_record_before_it_or_alone() {
        let reading = Reading::new(0);
        let past = |offsets: &[i64], next| Fetched {
            next,
            ..log(offsets)
        };
        let one = reading.hand_up(0, past(&[0], 2), 10, "o").expect("one");
        let none = reading.hand_up(2, past(&[], 3), 10, "o").expect("none");
        assert_eq!(none.len(), 0);
        assert_eq!(
            reading.next(),
            2,
            "not crossed while the record before is out"
        );
        for record in one {
            record.taken().expect("taken");
        }
        assert_eq!(reading.cursor(), 2);
        let none = reading.hand_up(2, past(&[], 3), 10, "o").expect("none");
        assert_eq!(none.len(), 0);
        assert_eq!((reading.cursor(), reading.next()), (3, 3));
        let cut = reading.hand_up(3, past(&[3, 4], 9), 1, "o").expect("cut");
        assert_eq!((cut.len(), reading.next()), (1, 4), "never past a record");
    }

    #[test]
    fn a_mark_moved_back_during_a_fetch_is_kept() {
        let reading = Reading::new(0);
        let first = handed(&reading, 0, &[0, 1], 10);
        let from = reading.next();
        drop(first);
        assert_eq!(handed(&reading, from, &[2], 10).len(), 1);
        assert_eq!(reading.next(), 0, "the failure's mark, not the fetch's");
    }

    #[test]
    fn a_record_at_the_last_offset_an_int64_holds_is_refused_and_nothing_handed_up() {
        let reading = Reading::new(i64::MAX - 1);
        let error = reading
            .hand_up(i64::MAX - 1, log(&[i64::MAX - 1, i64::MAX]), 10, "o")
            .expect_err("nothing past i64::MAX");
        assert!(error.message.contains("the last an INT64 holds"), "{error}");
        assert!(!error.retryable);
        assert_eq!(
            (reading.cursor(), reading.next()),
            (i64::MAX - 1, i64::MAX - 1),
            "the record before it is fetched again"
        );
    }
}
