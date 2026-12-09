"""Segmented box retransmission continuation and coverage-aware alert publication.

Public entry points:

* :class:`SegmentReplayCoordinator` — opens box sessions, accepts fault-prone
  segments (out-of-order / retransmit / empty / ahead), evaluates publication
  timing, and settles through the exact whole-box direct reconciliation path.
* :class:`PublicationPolicy` / :func:`decide_publication` — deterministic timing
  decision for the filter-change alert under missing segments.
* :class:`SegmentReplayVerificationRunner` /
  :func:`run_segment_replay_verification` — narrative acceptance checks including
  the thousand-pump 2x continuation performance gate.
"""

from spin_pump_reduce.segment_replay.contracts import (
    ACTION_HOLD,
    ACTION_PUBLISH_DEADLINE,
    ACTION_PUBLISH_EARLY,
    ACTION_PUBLISH_FINAL,
    ACTION_PUBLISH_PARTIAL,
    AlertDispatchResult,
    AlertRecord,
    ContinuationPerf,
    PublicationDecision,
    PublicationPolicy,
    SegmentAck,
    SegmentConflictError,
    SegmentDelivery,
    SegmentIncompleteError,
    SegmentReplayError,
    SegmentReplayReport,
    SegmentScenarioCheck,
    SegmentSessionNotFoundError,
    SegmentSettlement,
    SegmentVersionVoidedError,
    VerdictSnapshot,
)
from spin_pump_reduce.segment_replay.publication import decide_publication
from spin_pump_reduce.segment_replay.service import BoxSegmentSession, SegmentReplayCoordinator
from spin_pump_reduce.segment_replay.verification import (
    SegmentReplayVerificationRunner,
    build_clog_box,
    build_pump_roster,
    compare_segmented_vs_direct,
    measure_continuation_perf,
    run_segment_replay_verification,
)

# Semantic aliases for callers that prefer the feature-oriented names.
AlertPublishPolicy = PublicationPolicy
SegmentedBoxService = SegmentReplayCoordinator

__all__ = [
    "ACTION_HOLD",
    "ACTION_PUBLISH_DEADLINE",
    "ACTION_PUBLISH_EARLY",
    "ACTION_PUBLISH_FINAL",
    "ACTION_PUBLISH_PARTIAL",
    "AlertDispatchResult",
    "AlertPublishPolicy",
    "AlertRecord",
    "BoxSegmentSession",
    "ContinuationPerf",
    "PublicationDecision",
    "PublicationPolicy",
    "SegmentAck",
    "SegmentConflictError",
    "SegmentDelivery",
    "SegmentIncompleteError",
    "SegmentReplayError",
    "SegmentReplayReport",
    "SegmentReplayCoordinator",
    "SegmentReplayVerificationRunner",
    "SegmentScenarioCheck",
    "SegmentSessionNotFoundError",
    "SegmentSettlement",
    "SegmentVersionVoidedError",
    "SegmentedBoxService",
    "VerdictSnapshot",
    "build_clog_box",
    "build_pump_roster",
    "compare_segmented_vs_direct",
    "decide_publication",
    "measure_continuation_perf",
    "run_segment_replay_verification",
]
