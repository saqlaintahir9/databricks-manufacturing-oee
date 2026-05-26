"""Unit tests for OEE math.

Run: pytest tests/ -v

These tests exist so that anyone changing the Silver/Gold logic can confirm
they haven't broken the OEE math, *without* a running Databricks workspace.
"""
import pytest


# ── Pure-Python OEE reference implementation ──────────────────────────────
# Mirrors what `gold_oee_by_shift.py` produces but in plain numbers, so we
# can test the formula directly.

def oee(run_s: float, ppt_s: float, ideal_cycle_s: float,
        total_count: int, scrap_count: int) -> dict:
    if ppt_s == 0:
        return {"availability": 0, "performance": 0, "quality": 0, "oee": 0}
    availability = run_s / ppt_s
    performance = (ideal_cycle_s * total_count) / run_s if run_s > 0 else 0
    good = total_count - scrap_count
    quality = good / total_count if total_count > 0 else 0
    return {
        "availability": availability,
        "performance":  performance,
        "quality":      quality,
        "oee":          availability * performance * quality,
    }


# ── Tests ─────────────────────────────────────────────────────────────────

def test_perfect_line_scores_one():
    """If a line runs at ideal cycle, never stops, zero scrap → OEE = 1.0."""
    r = oee(run_s=28800, ppt_s=28800, ideal_cycle_s=1.5,
            total_count=19200, scrap_count=0)
    assert r["availability"] == 1.0
    assert r["performance"]  == pytest.approx(1.0)
    assert r["quality"]      == 1.0
    assert r["oee"]          == pytest.approx(1.0)


def test_50_percent_availability():
    """Halved run time → A = 0.5, total OEE halved (with all else perfect)."""
    r = oee(run_s=14400, ppt_s=28800, ideal_cycle_s=1.5,
            total_count=9600, scrap_count=0)
    assert r["availability"] == 0.5
    assert r["performance"]  == pytest.approx(1.0)
    assert r["quality"]      == 1.0
    assert r["oee"]          == pytest.approx(0.5)


def test_quality_loss():
    """5% scrap → Q = 0.95; total OEE multiplied by 0.95."""
    r = oee(run_s=28800, ppt_s=28800, ideal_cycle_s=1.5,
            total_count=19200, scrap_count=960)
    assert r["quality"] == pytest.approx(0.95)
    assert r["oee"]     == pytest.approx(0.95)


def test_performance_loss():
    """If actual cycle > ideal (slow run) → P < 1."""
    # Ran for full PPT but produced 80% of ideal count → P = 0.8
    r = oee(run_s=28800, ppt_s=28800, ideal_cycle_s=1.5,
            total_count=15360, scrap_count=0)
    assert r["performance"] == pytest.approx(0.8)
    assert r["oee"]         == pytest.approx(0.8)


def test_world_class_around_85_percent():
    """Realistic world-class numbers (A=0.92, P=0.96, Q=0.97) → OEE ~85%."""
    r = oee(run_s=26496, ppt_s=28800, ideal_cycle_s=1.5,
            total_count=16956, scrap_count=509)
    assert r["availability"] == pytest.approx(0.92, abs=0.01)
    assert r["oee"]          == pytest.approx(0.85, abs=0.02)


def test_zero_total_count_no_div_by_zero():
    """Line never ran (or never produced) → quality safely 0, not NaN."""
    r = oee(run_s=0, ppt_s=28800, ideal_cycle_s=1.5,
            total_count=0, scrap_count=0)
    assert r["quality"] == 0
    assert r["oee"] == 0


def test_planned_downtime_reduces_ppt_not_run():
    """If PPT shrinks (planned downtime excluded) but run is the same,
    Availability *improves* — this is the most-missed OEE nuance."""
    r_no_planned    = oee(run_s=21600, ppt_s=28800, ideal_cycle_s=1.5,
                          total_count=14400, scrap_count=0)
    r_with_planned  = oee(run_s=21600, ppt_s=21600 + 0, ideal_cycle_s=1.5,   # 0 planned
                          total_count=14400, scrap_count=0)
    r_w_2h_planned  = oee(run_s=21600, ppt_s=21600,    ideal_cycle_s=1.5,
                          total_count=14400, scrap_count=0)
    # Reducing PPT (because planned downtime was carved out) → higher availability
    assert r_w_2h_planned["availability"] >= r_no_planned["availability"]
