use pretty_assertions::assert_eq;
use rstest::rstest;

use super::*;

const fn v(major: u32, minor: u32) -> ProtocolVersion {
    ProtocolVersion { major, minor }
}

#[test]
fn the_current_version_is_2_4() {
    // 2.4 for 1.5.0: a script's Parcels on its assignment (`parcels_json`, decision 549), moved
    // once for the release; 2.3 was 1.3.0's (a connection's number in `Register`, decision 525).
    assert_eq!(PROTOCOL_VERSION, v(2, 4));
}

#[test]
fn a_1_1_workers_protocol_2_1_is_served() {
    // Upgrading the master first: its 1.1.0 workers keep working, their cleanups unbarriered.
    assert_eq!(
        check_worker_version(PROTOCOL_VERSION, Some(v(2, 1))),
        Ok(())
    );
}

#[test]
fn a_1_0_workers_protocol_2_0_is_served() {
    // Upgrading the master first: its 1.0.0 workers keep working, sending no usage.
    assert_eq!(
        check_worker_version(PROTOCOL_VERSION, Some(v(2, 0))),
        Ok(())
    );
}

#[rstest]
// B187: a 0.1 worker would run a DAG with fields added since 0.1.0 without them.
#[case(v(0, 1))]
// B240: a 1.0rc1 worker sends a start deadline and echoes nothing the master reads.
#[case(v(1, 0))]
fn the_master_refuses_an_earlier_schedrs_worker(#[case] worker: ProtocolVersion) {
    assert!(matches!(
        check_worker_version(PROTOCOL_VERSION, Some(worker)),
        Err(VersionMismatch::Major { .. })
    ));
}

#[rstest]
#[case(v(1, 4), v(1, 4))]
#[case(v(1, 4), v(1, 0))]
fn accepts_the_same_major_and_an_equal_or_lower_minor(
    #[case] master: ProtocolVersion,
    #[case] worker: ProtocolVersion,
) {
    assert_eq!(check_worker_version(master, Some(worker)), Ok(()));
}

#[test]
fn rejects_a_missing_version() {
    assert_eq!(
        check_worker_version(v(1, 0), None),
        Err(VersionMismatch::Missing)
    );
    assert_eq!(
        VersionMismatch::Missing.to_string(),
        "the worker sent no protocol version"
    );
}

#[rstest]
#[case(v(2, 0))]
#[case(v(0, 9))]
fn rejects_another_major(#[case] worker: ProtocolVersion) {
    let err = check_worker_version(v(1, 3), Some(worker)).unwrap_err();
    assert_eq!(
        err,
        VersionMismatch::Major {
            worker_major: worker.major,
            worker_minor: worker.minor,
            master_major: 1,
            master_minor: 3
        }
    );
    assert!(err.to_string().contains("different major version"), "{err}");
}

#[test]
fn rejects_a_newer_minor_and_says_to_upgrade_the_master() {
    let err = check_worker_version(v(1, 3), Some(v(1, 4))).unwrap_err();
    assert_eq!(
        err.to_string(),
        "worker protocol 1.4 is newer than the master's 1.3; upgrade the master first"
    );
}
