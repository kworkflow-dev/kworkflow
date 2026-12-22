#!/usr/bin/env bash
# Re-records the histories that internal/engine's TestReplayRecordedHistories replays, from
# real runs. The dispatch, audited human task, lane retry, stage loop and conversation
# histories need only Temporal at TEMPORAL_ADDRESS. The review loop history needs Temporal and
# KUBEBUILDER_ASSETS pointing at the envtest API server. The others need the e2e environment in
# test/e2e/README.md: Temporal, the kind cluster and a kagent gateway. For those, KUBECONFIG's
# current context must be the kind cluster. With dev, it records only the histories that need
# no kind cluster. No test re-records
# run_lane_retry_behind_timer_v0. It holds a run of the lane from before the version gate it
# pins, which today's code can't make.
#   hack/record-histories.sh [dev]
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ "${1:-}" != dev ]]; then
	: "${KUBECONFIG:?set KUBECONFIG to the kubeconfig of the kind cluster}"
fi
: "${KUBEBUILDER_ASSETS:?set KUBEBUILDER_ASSETS to the output of setup-envtest use -p path}"
export KW_E2E_RECORD_DIR="$PWD/internal/engine/testdata"
TEMPORAL_ADDRESS="${TEMPORAL_ADDRESS:-localhost:7233}" go test -count=1 ./internal/engine -run '^(TestEventDispatchHistoryReplays|TestAPersonsDecisionIsAuditedOnTheDevServer|TestLaneRemembersAnEventWhoseRetryWaitedBehindAFiredTimer|TestAStageLoopOnTheDevServer|TestAContinuedStageLoopSurvivesAWorkerRestart|TestAConversationOnTheDevServer)$'
go test -tags e2e -count=1 ./test/e2e -run '^TestReviewLoopThroughTheBinaries$'
if [[ "${1:-}" != dev ]]; then
	go test -tags e2e -count=1 ./test/e2e -run 'TestRealTemporalSemantics|TestEventToAgentToHuman|TestWaitEventRace|TestFanOutRespectsLimits|TestOneShotScheduleFiresOnce|TestKeyedEventsRunOneAtATime|TestReplacedRunIsCancelled'
fi
go test -count=1 ./internal/engine -run '^(TestReplayRecordedHistories|TestReplayRetryBehindTimerAtShortLinger)$'
