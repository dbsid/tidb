// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Direct transaction starts and eager timestamp warmup on the store oracle.

use std::sync::{mpsc, Arc};
use std::thread::{self, ThreadId};
use std::time::Duration;

use tikv_client::oracle::oracles::{PdOracle, PdOracleOptions, PdTimestampSource};
use tikv_client::oracle::{compose_ts, OracleResult};

use super::tikv_store::{store_runtime, TikvStore};

struct RecordingTso(mpsc::Sender<ThreadId>);

#[async_trait::async_trait]
impl PdTimestampSource for RecordingTso {
    async fn get_timestamp(&self) -> OracleResult<(i64, i64)> {
        self.0.send(thread::current().id()).unwrap();
        Ok((123, 4))
    }

    async fn get_min_timestamp(&self) -> OracleResult<(i64, i64)> {
        unreachable!()
    }

    async fn set_external_timestamp(&self, _: u64) -> OracleResult<()> {
        unreachable!()
    }

    async fn get_external_timestamp(&self) -> OracleResult<u64> {
        unreachable!()
    }
}

#[test]
fn begin_polls_the_installed_oracle_on_the_caller_and_warmup_starts_eagerly() {
    let runtime = store_runtime().unwrap();
    let inner = runtime
        .block_on(tikv_client::tikv::KvStore::new_with_pd_client(
            Arc::new(tikv_client::mock::MockPdClient::default()),
            Arc::new(tikv_client::tikv::MockSafePointKv::new()),
            tikv_client::Config::default(),
        ))
        .unwrap();
    let (sender, polls) = mpsc::channel();
    let oracle = runtime
        .block_on(PdOracle::new(
            Arc::new(RecordingTso(sender)),
            PdOracleOptions {
                no_update_timestamp: true,
                ..Default::default()
            },
        ))
        .unwrap();
    let caller = thread::current().id();
    assert_eq!(polls.try_recv().unwrap(), caller); // The oracle's initial timestamp.
    inner.set_oracle(Arc::new(oracle));
    let store = TikvStore::new(runtime, inner);

    assert_eq!(store.get_timestamp().unwrap(), compose_ts(123, 4));
    assert_eq!(
        polls.try_recv().unwrap(),
        caller,
        "immediate timestamp changed threads"
    );

    let warmup = store.get_timestamp_async();
    assert_ne!(polls.recv_timeout(Duration::from_secs(10)).unwrap(), caller);
    assert_eq!(warmup.wait().unwrap(), compose_ts(123, 4));
    store.close().unwrap();
}
