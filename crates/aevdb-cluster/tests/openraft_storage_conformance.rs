use aevdb_cluster::{AevDbRaftConfig, GraphStateMachine, OpenRaftLogStore};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::{ErrorSubject, ErrorVerb, StorageError};
use std::path::PathBuf;

struct PersistentStoreBuilder;

impl StoreBuilder<
    AevDbRaftConfig,
    OpenRaftLogStore<AevDbRaftConfig>,
    GraphStateMachine<AevDbRaftConfig>,
    tempfile::TempDir,
> for PersistentStoreBuilder {
    async fn build(
        &self,
    ) -> Result<
        (
            tempfile::TempDir,
            OpenRaftLogStore<AevDbRaftConfig>,
            GraphStateMachine<AevDbRaftConfig>,
        ),
        StorageError<AevDbRaftConfig>,
    > {
        let directory = tempfile::tempdir().map_err(|error| {
            StorageError::from_io_error(ErrorSubject::Store, ErrorVerb::Read, error)
        })?;
        let log = OpenRaftLogStore::open(directory.path().join("raft.wal")).map_err(|error| {
            StorageError::from_io_error(ErrorSubject::Logs, ErrorVerb::Write, error)
        })?;
        let state_machine =
            GraphStateMachine::open(directory.path().join("state.wal")).map_err(|error| {
                StorageError::from_io_error(ErrorSubject::StateMachine, ErrorVerb::Write, error)
            })?;
        Ok((directory, log, state_machine))
    }
}

#[tokio::test]
async fn persistent_storage_passes_openraft_storage_v2_suite() {
    Suite::<
        AevDbRaftConfig,
        OpenRaftLogStore<AevDbRaftConfig>,
        GraphStateMachine<AevDbRaftConfig>,
        PersistentStoreBuilder,
        tempfile::TempDir,
    >::test_all(PersistentStoreBuilder)
    .await
    .expect("OpenRaft storage-v2 conformance suite");
}
