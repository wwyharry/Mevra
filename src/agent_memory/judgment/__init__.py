"""Judgment, verification, attribution, and calibration domain (Design Spec §11, §6.8, §8.5 footnote, §19.6).

- `snapshot`: `RegisterJudgment` (§11.1) judgment snapshots and `JudgmentBasis` freezing;
- `verification`: verification plan state machine and due-plan scanning (§11.2);
- `outcomes`: `OutcomeEvent`, adapter settlement, and correction chains (§11.3, §11.7);
- `attribution`: three-layer attribution and bounded dependency propagation (§11.4, §11.5, §11.6);
- `calibration`: calibration contexts, Brier score, and confidence gating (§8.5 footnote, §19.6);
- `handlers`: `VERIFICATION_DUE` / `OUTCOME_ATTRIBUTION` worker handlers (§12.1).
"""
