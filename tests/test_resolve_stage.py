"""Which API stage a report run talks to.

The stage selects the store that holds the report's record and files. It is the environment that
created the report, not the platform's stage: cybercastor writes its own stack's stage into the
container, and one cybercastor serves both environments. See ``api.lib.RSReportsAPI.resolve_stage``.
"""

from __future__ import annotations

from api.lib.RSReportsAPI import resolve_stage


def test_reports_stage_wins_over_the_platform_stage(monkeypatch) -> None:
    """A staging report on the production cybercastor still talks to the staging store."""
    monkeypatch.setenv('REPORTS_STAGE', 'STAGING')
    monkeypatch.setenv('STAGE', 'PRODUCTION')
    assert resolve_stage() == 'STAGING'


def test_platform_stage_is_the_fallback(monkeypatch) -> None:
    """A container built before REPORTS_STAGE existed keeps working."""
    monkeypatch.delenv('REPORTS_STAGE', raising=False)
    monkeypatch.setenv('STAGE', 'PRODUCTION')
    assert resolve_stage() == 'PRODUCTION'


def test_no_stage_at_all_is_none(monkeypatch) -> None:
    """Nothing is invented here. The caller decides what a missing stage means."""
    monkeypatch.delenv('REPORTS_STAGE', raising=False)
    monkeypatch.delenv('STAGE', raising=False)
    assert resolve_stage() is None


def test_an_explicit_argument_wins_over_both(monkeypatch) -> None:
    """A command line beats the environment, so a by-hand run can point anywhere."""
    monkeypatch.setenv('REPORTS_STAGE', 'STAGING')
    monkeypatch.setenv('STAGE', 'PRODUCTION')
    assert resolve_stage('LOCAL') == 'LOCAL'
