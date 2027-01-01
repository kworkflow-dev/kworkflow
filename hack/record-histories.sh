#!/usr/bin/env bash
# Re-records the histories that TestReplayRecordedHistories in internal/engine,
# TestReplayRecordedApprovals in internal/authoring and TestReplayRecordedThreads in
# internal/chat/thread replay, from real runs on the Temporal server at TEMPORAL_ADDRESS and the
# envtest API server that KUBEBUILDER_ASSETS points at.
#   hack/record-histories.sh
set -euo pipefail
cd "$(dirname "$0")/.."
: "${KUBEBUILDER_ASSETS:?set KUBEBUILDER_ASSETS to the output of setup-envtest use -p path}"
export TEMPORAL_ADDRESS="${TEMPORAL_ADDRESS:-localhost:7233}"
export KW_E2E_RECORD_DIR="$PWD/internal/engine/testdata"
go test -count=1 ./internal/engine -run '^(TestEventDispatchHistoryReplays|TestAPersonsDecisionIsAuditedOnTheDevServer|TestLaneRemembersAnEventWhoseRetryWaitedBehindAFiredTimer|TestLaneRechecksATerminatedRunOnTheDevServer|TestAStageLoopOnTheDevServer|TestADocumentOnTheDevServer|TestASecondMessageWhileTheAgentAnswersOnTheDevServer|TestAContinuedStageLoopSurvivesAWorkerRestart|TestAConversationOnTheDevServer|TestAThreadOnTheDevServer|TestARunsAgentOnTheDevServer|TestACancelledRunEndsCanceled|TestAPartlyFailedWave|TestCancellingARunCancelsItsCalls|TestACallsRunIsAlwaysSet|TestADiscussionOnTheDevServer|TestAMessageEndsAWaitOnTheDevServer|TestAMessageWhileTheAgentWorksOnTheDevServer|TestACrashDuringAQuestionToAColleague|TestACrashDuringAnInterrupt|TestAMessageTurnOfARunWithAThread|TestARunTellsItsThreadThatItEnded|TestAFirstVisitTakesWhatTheMailboxHeldOnTheDevServer|TestShownEventsOnTheDevServer|TestAShownWaitInAParallelOnTheDevServer)$'
go test -tags e2e -count=1 ./test/e2e -run '^(TestReviewLoopThroughTheBinaries|TestRealTemporalSemantics|TestWaitEventRace|TestFanOutRespectsLimits|TestOneShotScheduleFiresOnce|TestKeyedEventsRunOneAtATime|TestReplacedRunIsCancelled)$'
KW_E2E_RECORD_DIR="$PWD/internal/authoring/testdata" go test -count=1 ./internal/authoring -run '^TestApprovalsOnTheDevServer$'
KW_E2E_RECORD_DIR="$PWD/internal/chat/thread/testdata" go test -count=1 ./internal/chat/thread -run '^(TestAWholeThreadOnTheDevServer|TestAnAskedRunHasOneThread|TestACardStartsWhatItShows|TestATalkOnTheDevServer|TestAStartThatWaitsOnTheDevServer|TestAnInterruptOnTheDevServer|TestARefusedPersonOnTheDevServer|TestAThreadShowsTheWorkOfAFullRun|TestARunInAChannelOfItsOwn)$'
# The SDK writes this computer's name into each identity and each sticky queue's name.
perl -pi -e 's/("identity": *")[^"]*@[^"]*"/$1test"/g; s/("name": *")[^":]+(:[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")/$1sticky$2/g' \
  internal/{engine,authoring,chat/thread}/testdata/*.json
go test -count=1 ./internal/engine ./internal/authoring ./internal/chat/thread -run '^(TestReplayRecordedHistories|TestReplayRetryBehindTimerAtShortLinger|TestReplayRecordedApprovals|TestReplayRecordedThreads)$'
go test -count=1 ./test/docnames -run '^TestHistoriesNameNoComputer$'
