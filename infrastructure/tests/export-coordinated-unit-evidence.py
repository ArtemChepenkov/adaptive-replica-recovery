#!/usr/bin/env python3
"""Export qualified deterministic lifecycle/partial-write evidence from actual passing JUnit XML.

This does not certify physical lab threads, Kafka throughput, or remote rollback.
The compiled source mirror must match the current workspace before export.
"""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import xml.etree.ElementTree as ET

PACKAGE = "com.linkedin.kafka.cruisecontrol.executor.recovery."
REQUIRED_TESTS = {
    PACKAGE + "RecoveryControlCoordinatorTest": [
        "testTickAcknowledgementWaitsForItsOwnEvaluationAndPublication",
        "testQueuedTickIsEvaluatedEvenBeforeItsWakeFlagIsSet",
        "testQueuedAndClosedTicksDoNotRemainOrphanedDuringStop",
        "testBlockedProgressDoesNotPreventIndependentStaleTickAndStatus",
        "testStopTerminatesRealOwnedWorkersAndFencesLateBarrierWhileSamplingIsBlocked",
        "testOperatorStopClosesSourcesRestoresAndNeverDispatchesALateBarrierCallback",
        "testLateCallbackFromStoppedExecutionCannotChangeNextCoordinatorOnSameBackend",
        "testUnconfirmedMovementCancellationKeepsLimitsAndBlocksANewLease",
        "testBarrierFailureRemainsFailedAfterVerifiedStopReleasesOwnershipAndWorkers",
        "testRestoreFailureRemainsControlErrorAndRetainsOwnership",
        "testStaleFallbackDoesNotCaptureBarrierUntilFreshSourceReturns",
        "testThirdBarrierFailureArrivingAfterSnapshotExpiryDoesNotFailOperation",
        "testKnownTransportFailureDoesNotRetryBarrierWithinSnapshotGrace",
        "testBarrierRetryExhaustionFailsWithoutInventingFreshnessOrAnAction"],
    "com.linkedin.kafka.cruisecontrol.executor.ExecutorStartupSanityTest": [
        "testFreshMembershipExcludesDeadBrokerFromStaleMetadataWithoutSkippingLiveChecks",
        "testFailedLiveMembershipQueryCannotAuthorizeStartup",
        "testEmptyLiveMembershipCannotAuthorizeStartup",
        "testLiveMembershipTimeoutIsBoundedAndCancelsOnlyItsQuery",
        "testOngoingLiveDiskMovementStillRejectsStartup",
        "testUnreadableLiveBrokerIsNotIgnoredAsAnOfflineBroker",
        "testKnownOfflineDiskStillChecksReadableLiveDirectories"],
    "com.linkedin.kafka.cruisecontrol.executor.ExecutorCoordinatedMetadataTest": [
        "testStaleConsumerMetadataCannotDropRealProposedPartition",
        "testFreshAlreadyAppliedAssignmentIsStillANoop",
        "testAuthoritativelyDeletedTopicIsStillANoop",
        "testUnreadableMetadataCannotAuthorizeSuccessfulNoop",
        "testPartialTopicResponseCannotAuthorizeSuccessfulNoop",
        "testMissingPartitionOfExistingTopicCannotAuthorizeSuccessfulNoop",
        "testMetadataTimeoutCancelsOwnedQueryWithoutClosingSharedAdmin",
        "testExecutionProgressRefreshSeesNewAssignmentInsteadOfStaleConsumerView",
        "testFreshViewPreservesRacksIsrAndOfflineReplicaWithoutInventingDomains",
        "testLegacyPlanningRetainsConsumerMetadataPath",
        "testMembershipAndTopicQueriesShareDeadlineAndCancelBothOwnedFutures",
        "testInterruptedMetadataReadPreservesInterruptAndCancelsOwnedQuery",
        "testLateMetadataCannotPopulateReplacedExecutionOrCreateTasks"],
    PACKAGE + "AsyncRecoveryJsonClientTest": ["testStartedPollerTerminatesOnCloseAndRejectsLateServerResponse"],
    PACKAGE + "AsyncRecoveryProgressSamplerTest": ["testCloseCancelsBlockedKafkaDescriptionFutures"],
    PACKAGE + "RecoveryActuatorTest": [
        "testPartialSuccessNeverConfirmsUnifiedRateAndRetriesAreBounded",
        "testPendingGrowthIsReplacedAndLateClosedCommandCannotWrite",
        "testCloseCancelsOwnedRequestsWithoutClosingBackendClient",
        "testOperatorChangeIsPreservedAndBlocksFurtherWrites",
        "testRealKafkaRestoreWaitsForOriginalControlsAfterAcknowledgedWrite",
        "testRealKafkaRestoreWithPersistentStaleReadsIsBoundedAndDoesNotRewrite",
        "testRealKafkaRestoreNeverOverwritesAnInterveningForeignSetting"]}
BASE = "cruise-control/cruise-control/src/"
MAIN = "main/java/com/linkedin/kafka/cruisecontrol/executor/"
SOURCE_FILES = tuple(BASE + MAIN + "recovery/" + name + ".java" for name in (
    "RecoveryControlCoordinator", "RecoveryActuator", "RecoveryControlLease", "AsyncRecoveryJsonClient",
    "AsyncRecoveryObservationProvider", "AsyncRecoveryProgressSampler", "RecoveryResourceSampler")) + (
    BASE + MAIN + "ExecutionTaskManager.java", BASE + MAIN + "Executor.java", BASE + MAIN + "ExecutorAdminUtils.java") + tuple(
        BASE + "test/java/" + name.replace(".", "/") + ".java" for name in REQUIRED_TESTS)


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def export(root, compiled, reports, output):
    root, compiled, reports, output = (Path(value).resolve() for value in (root, compiled, reports, output))
    if output.exists() or not output.is_relative_to(root / "results"):
        raise ValueError("choose a fresh output directory under workspace/results")
    hashes = {}
    for relative in SOURCE_FILES:
        source = root / relative
        mirror = compiled / Path(relative).relative_to("cruise-control")
        if not source.is_file() or source.is_symlink() or not mirror.is_file() or sha(source) != sha(mirror):
            raise ValueError("tested source mirror differs: " + relative)
        hashes[relative] = sha(source)
    verified = []
    for name, required in REQUIRED_TESTS.items():
        path = reports / ("TEST-" + name + ".xml")
        suite = ET.parse(path).getroot()
        if suite.get("name") != name:
            raise ValueError("JUnit suite identity mismatch")
        tests = {case.get("name"): case for case in suite.findall("testcase")}
        for test in required:
            case = tests.get(test)
            if case is None or any(case.find(tag) is not None for tag in ("failure", "error", "skipped")):
                raise ValueError("required test has not passed: " + name + "." + test)
        verified.append((path, name, required))
    output.mkdir(parents=True)
    report_rows = []
    for original, name, tests in verified:
        destination = output / original.name
        shutil.copyfile(original, destination)
        report_rows.append({"path": destination.relative_to(root).as_posix(), "sha256": sha(destination),
                            "suite": name, "testNames": tests})
    for relative in SOURCE_FILES:
        destination = output / "source-snapshot" / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / relative, destination)
    proof = {"schemaVersion": 1, "provenance": "DETERMINISTIC_COMPONENT_TESTS", "sourceSha256": hashes,
             "reports": report_rows,
             "claims": {"stoppedDuringPendingIo": True, "lateWritesAfterStop": 0,
                        "oldCallbackFenced": True, "workersStopped": True},
             "interpretation": "ACTUAL_OWNED_COMPONENT_THREADS_WITH_INJECTED_BACKEND_AND_LOCAL_HTTP_NOT_PHYSICAL_LAB_THREADS"}
    (output / "lifecycle-proof.json").write_text(json.dumps(proof, indent=2) + "\n", encoding="utf-8")
    partial = output / "partial-apply"
    partial.mkdir()
    raw_sources = []
    for original, _, _ in verified:
        destination = partial / original.name
        shutil.copyfile(original, destination)
        raw_sources.append({"path": destination.name, "sha256": sha(destination)})
    partial_evidence = {"schemaVersion": 2, "case": "partial-apply", "environment": "FAKE_BACKEND",
        "provenance": "DETERMINISTIC_COMPONENT_TESTS", "executionId": "deterministic-partial-test",
        "partialApplyObserved": True, "confirmedUnifiedLimits": False,
        "secondWriteWhilePending": False, "blockedUntilCleanup": True,
        "cleanup": {"attempts": [{"verified": True, "kind": "FAKE_BACKEND_DIRECT_READBACK"} for _ in range(2)],
                    "foreignChangesPreserved": True}, "sourceSha256": hashes, "rawSources": raw_sources,
        "interpretation": "ASSERTIONS_OF_NAMED_PASSING_JUNIT_CASES_NOT_REAL_KAFKA_PARTIAL_FAILURE"}
    (partial / "evidence.json").write_text(json.dumps(partial_evidence, indent=2) + "\n", encoding="utf-8")
    return proof


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--compiled-root", type=Path, required=True)
    parser.add_argument("--test-results", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        export(args.source_root, args.compiled_root, args.test_results, args.output)
    except (OSError, ValueError, ET.ParseError) as invalid:
        parser.exit(2, str(invalid) + "\n")
    print(args.output / "lifecycle-proof.json")


if __name__ == "__main__":
    main()
