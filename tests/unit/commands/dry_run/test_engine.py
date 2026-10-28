"""Unit tests for the DryRunEngine orchestrator."""

from __future__ import annotations

from typing import List
from unittest.mock import MagicMock

from smus_cicd.commands.dry_run.engine import DryRunEngine
from smus_cicd.commands.dry_run.models import (
    DryRunContext,
    Finding,
    Phase,
    Severity,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_checker_mock(findings: List[Finding]) -> MagicMock:
    """Return a mock checker whose check() returns the given findings."""
    mock = MagicMock()
    mock.check.return_value = findings
    return mock


PHASE_ORDER = list(Phase)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestPhaseOrdering:
    """Verify all phases run in the correct order."""

    def test_all_phases_run_in_order(self):
        """When manifest validation passes, all phases should execute in order."""
        engine = DryRunEngine(
            manifest_file="manifest.yaml",
            stage_name="dev",
        )

        call_order: list[Phase] = []

        def _make_tracking_checker(phase: Phase) -> MagicMock:
            mock = MagicMock()

            def track_check(context):
                call_order.append(phase)
                return [Finding(severity=Severity.OK, message=f"{phase.value} OK")]

            mock.check.side_effect = track_check
            return mock

        # Replace all checkers with tracking mocks
        engine._checkers = [
            (phase, _make_tracking_checker(phase)) for phase in PHASE_ORDER
        ]

        report = engine.run()

        assert call_order == PHASE_ORDER
        assert len(report.findings_by_phase) == len(PHASE_ORDER)
        for phase in PHASE_ORDER:
            assert phase in report.findings_by_phase


class TestEarlyTermination:
    """Verify fail-fast on manifest validation errors."""

    def test_manifest_error_stops_execution(self):
        """When ManifestChecker returns ERROR, engine stops after Phase 1."""
        engine = DryRunEngine(
            manifest_file="manifest.yaml",
            stage_name="dev",
        )

        manifest_checker = _make_checker_mock(
            [Finding(severity=Severity.ERROR, message="Manifest parse error")]
        )
        bundle_checker = _make_checker_mock(
            [Finding(severity=Severity.OK, message="Bundle OK")]
        )

        engine._checkers = [
            (Phase.MANIFEST_VALIDATION, manifest_checker),
            (Phase.BUNDLE_EXPLORATION, bundle_checker),
        ]

        report = engine.run()

        # Only manifest phase should have findings
        assert Phase.MANIFEST_VALIDATION in report.findings_by_phase
        assert Phase.BUNDLE_EXPLORATION not in report.findings_by_phase

        # Bundle checker should never have been called
        bundle_checker.check.assert_not_called()

        # Report should have the error
        assert report.error_count == 1
        assert report.has_blocking_errors(Phase.MANIFEST_VALIDATION)

    def test_manifest_warning_continues(self):
        """When ManifestChecker returns only WARNING, engine continues."""
        engine = DryRunEngine(
            manifest_file="manifest.yaml",
            stage_name="dev",
        )

        manifest_checker = _make_checker_mock(
            [Finding(severity=Severity.WARNING, message="Unresolved env var")]
        )
        bundle_checker = _make_checker_mock(
            [Finding(severity=Severity.OK, message="Bundle OK")]
        )

        engine._checkers = [
            (Phase.MANIFEST_VALIDATION, manifest_checker),
            (Phase.BUNDLE_EXPLORATION, bundle_checker),
        ]

        report = engine.run()

        assert Phase.MANIFEST_VALIDATION in report.findings_by_phase
        assert Phase.BUNDLE_EXPLORATION in report.findings_by_phase
        bundle_checker.check.assert_called_once()


class TestFullFlow:
    """Verify full flow with mixed findings."""

    def test_mixed_findings_all_collected(self):
        """Engine collects all findings from all phases when no manifest error."""
        engine = DryRunEngine(
            manifest_file="manifest.yaml",
            stage_name="dev",
        )

        checkers_and_findings = [
            (
                Phase.MANIFEST_VALIDATION,
                [
                    Finding(severity=Severity.OK, message="Manifest OK"),
                ],
            ),
            (
                Phase.BUNDLE_EXPLORATION,
                [
                    Finding(severity=Severity.OK, message="Bundle OK"),
                    Finding(severity=Severity.WARNING, message="Extra file in bundle"),
                ],
            ),
            (
                Phase.PERMISSION_VERIFICATION,
                [
                    Finding(severity=Severity.ERROR, message="Missing s3:PutObject"),
                ],
            ),
            (
                Phase.CONNECTIVITY,
                [
                    Finding(severity=Severity.OK, message="Domain reachable"),
                ],
            ),
            (
                Phase.PROJECT_INIT,
                [
                    Finding(severity=Severity.OK, message="Project exists"),
                ],
            ),
            (
                Phase.QUICKSIGHT,
                [
                    Finding(severity=Severity.OK, message="No QuickSight configured"),
                ],
            ),
            (
                Phase.STORAGE_DEPLOYMENT,
                [
                    Finding(severity=Severity.OK, message="Storage OK"),
                ],
            ),
            (
                Phase.GIT_DEPLOYMENT,
                [
                    Finding(severity=Severity.OK, message="Git OK"),
                ],
            ),
            (
                Phase.CATALOG_IMPORT,
                [
                    Finding(
                        severity=Severity.WARNING, message="Missing optional field"
                    ),
                ],
            ),
            (
                Phase.DEPENDENCY_VALIDATION,
                [
                    Finding(severity=Severity.ERROR, message="Missing Glue table"),
                ],
            ),
            (
                Phase.WORKFLOW_VALIDATION,
                [
                    Finding(severity=Severity.OK, message="Workflows OK"),
                ],
            ),
            (
                Phase.BOOTSTRAP_ACTIONS,
                [
                    Finding(severity=Severity.OK, message="Bootstrap OK"),
                ],
            ),
        ]

        engine._checkers = [
            (phase, _make_checker_mock(findings))
            for phase, findings in checkers_and_findings
        ]

        report = engine.run()

        # All 12 phases should be present
        assert len(report.findings_by_phase) == 12

        # Verify counts
        assert report.ok_count == 9
        assert report.warning_count == 2
        assert report.error_count == 2

    def test_errors_in_later_phases_do_not_stop_execution(self):
        """Errors in phases after manifest do not cause early termination."""
        engine = DryRunEngine(
            manifest_file="manifest.yaml",
            stage_name="dev",
        )

        engine._checkers = [
            (
                Phase.MANIFEST_VALIDATION,
                _make_checker_mock([Finding(severity=Severity.OK, message="OK")]),
            ),
            (
                Phase.BUNDLE_EXPLORATION,
                _make_checker_mock(
                    [Finding(severity=Severity.ERROR, message="Bad bundle")]
                ),
            ),
            (
                Phase.PERMISSION_VERIFICATION,
                _make_checker_mock([Finding(severity=Severity.OK, message="Perms OK")]),
            ),
        ]

        report = engine.run()

        # All three phases should have run
        assert len(report.findings_by_phase) == 3
        assert report.error_count == 1


class TestReportCounts:
    """Verify report counts are correct after full flow."""

    def test_empty_findings(self):
        """Engine handles checkers that return empty findings lists."""
        engine = DryRunEngine(
            manifest_file="manifest.yaml",
            stage_name="dev",
        )

        engine._checkers = [
            (Phase.MANIFEST_VALIDATION, _make_checker_mock([])),
            (Phase.BUNDLE_EXPLORATION, _make_checker_mock([])),
        ]

        report = engine.run()

        # Manifest phase returned no findings (no errors), so engine continues
        assert report.ok_count == 0
        assert report.warning_count == 0
        assert report.error_count == 0

    def test_context_is_shared_across_checkers(self):
        """All checkers receive the same DryRunContext instance."""
        engine = DryRunEngine(
            manifest_file="manifest.yaml",
            stage_name="dev",
            bundle_path="/tmp/bundle.zip",
        )

        contexts_seen: list[DryRunContext] = []

        def _capture_context_checker():
            mock = MagicMock()

            def capture(context):
                contexts_seen.append(context)
                return [Finding(severity=Severity.OK, message="OK")]

            mock.check.side_effect = capture
            return mock

        engine._checkers = [
            (Phase.MANIFEST_VALIDATION, _capture_context_checker()),
            (Phase.BUNDLE_EXPLORATION, _capture_context_checker()),
        ]

        engine.run()

        assert len(contexts_seen) == 2
        assert contexts_seen[0] is contexts_seen[1]
        assert contexts_seen[0].manifest_file == "manifest.yaml"
        assert contexts_seen[0].stage_name == "dev"
        assert contexts_seen[0].bundle_path == "/tmp/bundle.zip"


class TestMultiTargetDryRun:
    """A comma-separated stage_name validates every target independently."""

    @staticmethod
    def _make_engine(stage_name, error_for_stage=None):
        """Engine whose checkers record (phase, context) and emit fresh findings.

        If ``error_for_stage`` is set, the manifest checker returns an ERROR
        for that stage only.
        """
        engine = DryRunEngine(manifest_file="manifest.yaml", stage_name=stage_name)
        seen: list = []

        def _checker(phase):
            mock = MagicMock()

            def check(context):
                seen.append((phase, context))
                if (
                    phase == Phase.MANIFEST_VALIDATION
                    and context.stage_name == error_for_stage
                ):
                    return [Finding(severity=Severity.ERROR, message="bad manifest")]
                return [
                    Finding(
                        severity=Severity.OK,
                        message=f"{phase.value} OK",
                        resource="res" if phase == Phase.STORAGE_DEPLOYMENT else None,
                    )
                ]

            mock.check.side_effect = check
            return mock

        engine._checkers = [(phase, _checker(phase)) for phase in PHASE_ORDER]
        return engine, seen

    def test_every_stage_runs_all_phases_with_own_context(self):
        engine, seen = self._make_engine("a,b")

        report = engine.run()

        stages = [ctx.stage_name for _, ctx in seen]
        assert stages == ["a"] * len(PHASE_ORDER) + ["b"] * len(PHASE_ORDER)
        assert [p for p, _ in seen] == PHASE_ORDER + PHASE_ORDER
        ctx_a, ctx_b = seen[0][1], seen[len(PHASE_ORDER)][1]
        assert ctx_a is not ctx_b

        manifest_findings = report.findings_by_phase[Phase.MANIFEST_VALIDATION]
        assert [f.message for f in manifest_findings] == [
            f"[a] {Phase.MANIFEST_VALIDATION.value} OK",
            f"[b] {Phase.MANIFEST_VALIDATION.value} OK",
        ]
        assert [f.details["stage"] for f in manifest_findings] == ["a", "b"]
        storage = report.findings_by_phase[Phase.STORAGE_DEPLOYMENT]
        assert [f.resource for f in storage] == ["[a] res", "[b] res"]
        assert report.ok_count == 2 * len(PHASE_ORDER)

    def test_error_in_one_stage_still_validates_others(self):
        engine, seen = self._make_engine("a,b", error_for_stage="b")

        report = engine.run()

        assert report.error_count == 1
        b_phases = [p for p, ctx in seen if ctx.stage_name == "b"]
        assert b_phases == [Phase.MANIFEST_VALIDATION]  # b fails fast
        a_phases = [p for p, ctx in seen if ctx.stage_name == "a"]
        assert a_phases == PHASE_ORDER
        errors = [
            f
            for findings in report.findings_by_phase.values()
            for f in findings
            if f.severity == Severity.ERROR
        ]
        assert errors[0].message == "[b] bad manifest"

    def test_error_in_first_stage_still_validates_second(self):
        engine, seen = self._make_engine("a,b", error_for_stage="a")

        report = engine.run()

        assert report.error_count == 1
        assert [p for p, ctx in seen if ctx.stage_name == "b"] == PHASE_ORDER

    def test_duplicate_targets_run_once_unprefixed(self):
        engine, seen = self._make_engine("a, a")

        report = engine.run()

        assert [ctx.stage_name for _, ctx in seen] == ["a"] * len(PHASE_ORDER)
        msg = report.findings_by_phase[Phase.MANIFEST_VALIDATION][0].message
        assert msg == f"{Phase.MANIFEST_VALIDATION.value} OK"

    def test_single_stage_unprefixed(self):
        engine, seen = self._make_engine("dev")

        report = engine.run()

        assert seen[0][1].stage_name == "dev"
        msg = report.findings_by_phase[Phase.MANIFEST_VALIDATION][0].message
        assert not msg.startswith("[")

    def test_only_separators_passes_raw_value(self):
        engine, seen = self._make_engine(" , ")

        engine.run()

        # Raw value reaches the manifest checker, whose own split yields no
        # usable name and reports the missing target as before.
        assert seen[0][1].stage_name == " , "

    def test_shared_findings_are_not_mutated(self):
        """Checkers that return the same Finding object for every stage must
        not see it rewritten by the per-stage prefixing."""
        shared = Finding(severity=Severity.OK, message="shared")
        engine = DryRunEngine(manifest_file="manifest.yaml", stage_name="a,b")
        engine._checkers = [(Phase.MANIFEST_VALIDATION, _make_checker_mock([shared]))]

        report = engine.run()

        assert shared.message == "shared"
        assert [
            f.message for f in report.findings_by_phase[Phase.MANIFEST_VALIDATION]
        ] == [
            "[a] shared",
            "[b] shared",
        ]
