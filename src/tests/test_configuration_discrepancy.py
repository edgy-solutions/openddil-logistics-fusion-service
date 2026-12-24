"""ADR-0035 IH-2 (amended 2026-12-24): configuration_discrepancy on the
logistics status.

The configuration factor is capped at DEGRADED, so overall_severity alone
cannot tell an asset degraded only by its configuration records from one
degraded in operation. configuration_discrepancy names the difference. It
adds no severity and claims no waiver.
"""
from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone

import pytest
from google.protobuf.json_format import MessageToDict

from fusion import rules
from fusion.rules import FusionInputs, compute_logistics_status
from fusion.thresholds import Thresholds

from openddil.configuration.v1 import as_maintained_pb2 as cm
from openddil.logistics.v1 import logistics_status_pb2 as ls
from openddil.logistics.v1 import windowed_telemetry_pb2 as win
from openddil.telemetry.v1 import telemetry_pb2 as tel

ASSET_ID = "USA-ARMY-1HBCT-M1A2-4773"
VARIANT = "M1A2-SEPv3"

UNSPECIFIED = "CONFIGURATION_DISCREPANCY_STATE_UNSPECIFIED"
NONE = "CONFIGURATION_DISCREPANCY_STATE_NONE"
GREEN = "CONFIGURATION_DISCREPANCY_STATE_OPERATIONALLY_GREEN"
WITH_OTHERS = "CONFIGURATION_DISCREPANCY_STATE_WITH_OTHER_FACTORS"


@pytest.fixture(autouse=True)
def _declare_test_variant():
    rules.set_wear_manifest_for_test(
        {VARIANT: {"track", "engine", "barrel", "suspension", "transmission"}}
    )
    yield
    rules.set_wear_manifest_for_test(None)


def _now_ns() -> int:
    return int(time.time() * 1_000_000_000)


def _telemetry(*, fuel_value: float, sample_time_ns: int | None) -> tel.EntityTelemetryEvent:
    evt = tel.EntityTelemetryEvent()
    evt.asset.asset_id = ASSET_ID
    evt.asset.platform_variant = VARIANT
    evt.sustainment.fluids.fuel_remaining.value = fuel_value
    evt.sustainment.fluids.fuel_remaining.unit = "%"
    if sample_time_ns is not None:
        evt.provenance.sample_time.FromNanoseconds(sample_time_ns)
    return evt


def _windows() -> win.WindowedTelemetry:
    w = win.WindowedTelemetry()
    w.asset_id = ASSET_ID
    w.platform_variant = VARIANT
    return w


def _cm_state(status: str | int) -> cm.AsMaintainedConfiguration:
    # A name, or a bare number for a status the enum does not have.
    state = cm.AsMaintainedConfiguration()
    state.asset_id = ASSET_ID
    state.baseline_id = "M1A2-SEPv3-Baseline-2024.2"
    state.overall_status = (cm.ConfigurationStatus.Value(status)
                            if isinstance(status, str) else status)
    return state


# A configuration status number no ConfigurationStatus value has.
UNMAPPED = 99


def _status(cm_status: str | int | None, *, fuel: float = 85.0,
            age_s: float | None = 30.0) -> ls.AssetLogisticsStatus:
    # age_s=None: telemetry with no sample time.
    now = _now_ns()
    inputs = FusionInputs(
        asset_id=ASSET_ID,
        platform_variant=VARIANT,
        latest_telemetry=_telemetry(
            fuel_value=fuel,
            sample_time_ns=None if age_s is None else now - int(age_s * 1e9)),
        telemetry_windows=_windows(),
        cm_state=_cm_state(cm_status) if cm_status is not None else None,
    )
    return compute_logistics_status(inputs, Thresholds.from_env(), now)


def _state_name(status: ls.AssetLogisticsStatus) -> str:
    return ls.ConfigurationDiscrepancyState.Name(status.configuration_discrepancy)


def _factor_ids(status: ls.AssetLogisticsStatus) -> set[str]:
    return {f.factor_id for f in status.constraining_factors}


# ---------------------------------------------------------------------------
# The cap site: the configuration factor alone holds the status at DEGRADED,
# and the state names it.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("cm_status", [
    "CONFIG_STATUS_MAJOR_DISCREPANCY",
    "CONFIG_STATUS_NOT_MISSION_CAPABLE",
])
def test_configuration_only_is_operationally_green(cm_status):
    status = _status(cm_status)
    # The cap still holds, and the factor is still listed.
    assert status.overall_severity == ls.LOGISTICS_SEVERITY_DEGRADED
    assert _factor_ids(status) == {"cm.overall_status"}
    assert _state_name(status) == GREEN


@pytest.mark.parametrize("cm_status", [
    "CONFIG_STATUS_MAJOR_DISCREPANCY",
    "CONFIG_STATUS_NOT_MISSION_CAPABLE",
])
def test_configuration_with_low_fuel_is_with_other_factors(cm_status):
    status = _status(cm_status, fuel=1.0)
    assert "cm.overall_status" in _factor_ids(status)
    assert len(_factor_ids(status)) >= 2
    assert status.overall_severity > ls.LOGISTICS_SEVERITY_DEGRADED
    assert _state_name(status) == WITH_OTHERS


def test_configuration_with_stale_inputs_is_with_other_factors():
    # A staleness factor is a factor that is not OK: the asset is not shown
    # green in operation when its inputs are old.
    stale_s = Thresholds.from_env().stale_input_seconds * 10
    status = _status("CONFIG_STATUS_MAJOR_DISCREPANCY", age_s=stale_s)
    assert "cm.overall_status" in _factor_ids(status)
    assert "stale_inputs" in _factor_ids(status)
    assert _state_name(status) == WITH_OTHERS


@pytest.mark.parametrize("cm_status", [
    "CONFIG_STATUS_IN_COMPLIANCE",
    # A minor discrepancy raises no configuration factor.
    "CONFIG_STATUS_MINOR_DISCREPANCY",
])
def test_no_configuration_factor_is_none(cm_status):
    status = _status(cm_status)
    assert "cm.overall_status" not in _factor_ids(status)
    assert status.overall_severity == ls.LOGISTICS_SEVERITY_OK
    assert _state_name(status) == NONE


def test_no_configuration_factor_with_low_fuel_is_none():
    status = _status("CONFIG_STATUS_IN_COMPLIANCE", fuel=1.0)
    assert status.overall_severity > ls.LOGISTICS_SEVERITY_DEGRADED
    assert _state_name(status) == NONE


# ---------------------------------------------------------------------------
# Unknown never reads as NONE.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fuel", [85.0, 1.0])
@pytest.mark.parametrize("cm_status", [
    None,                          # no configuration state yet
    "CONFIG_STATUS_UNSPECIFIED",
    UNMAPPED,                      # a number the enum does not have
])
def test_an_unknown_configuration_status_is_unspecified(cm_status, fuel):
    status = _status(cm_status, fuel=fuel)
    # No factor, as before: the severity is unchanged.
    assert "cm.overall_status" not in _factor_ids(status)
    assert _state_name(status) == UNSPECIFIED


@pytest.mark.parametrize("cm_status", [
    "CONFIG_STATUS_MAJOR_DISCREPANCY",
    "CONFIG_STATUS_NOT_MISSION_CAPABLE",
])
def test_configuration_only_with_no_sample_time_is_unspecified(cm_status):
    # Staleness cannot be judged, so the asset is not shown green in
    # operation; nor is it shown with other factors, since none is known.
    status = _status(cm_status, age_s=None)
    assert status.overall_severity == ls.LOGISTICS_SEVERITY_DEGRADED
    assert _factor_ids(status) == {"cm.overall_status"}
    assert _state_name(status) == UNSPECIFIED


def test_configuration_with_low_fuel_and_no_sample_time_is_with_other_factors():
    # Another factor is known not OK, whatever staleness would have said.
    status = _status("CONFIG_STATUS_MAJOR_DISCREPANCY", fuel=1.0, age_s=None)
    assert _state_name(status) == WITH_OTHERS


def test_in_compliance_with_no_sample_time_is_none():
    # Staleness matters only to the green case: with no configuration
    # factor, the state is NONE whatever the sample time.
    status = _status("CONFIG_STATUS_IN_COMPLIANCE", age_s=None)
    assert _state_name(status) == NONE


# ---------------------------------------------------------------------------
# A capability-only asset: no telemetry, only the weapons-capability feed.
# Its feed's age is not judged, so it is never shown green in operation.
# ---------------------------------------------------------------------------
def _capability_only(cm_status: str | None, *,
                     ammo: int = 40) -> ls.AssetLogisticsStatus:
    snapshot = {
        "schema_revision": 1,
        "asset_id": ASSET_ID,
        "schema_version": "002.3",
        "mode": "SIMULATION",
        "capabilities": [{
            "capability_id": "MRAD_Interceptor", "store_location": 1,
            "store_category": "AIR", "ammo": ammo, "simulated": True,
        }],
    }
    inputs = FusionInputs(
        asset_id=ASSET_ID,
        platform_variant=VARIANT,
        latest_telemetry=None,
        telemetry_windows=None,
        cm_state=_cm_state(cm_status) if cm_status is not None else None,
        capability_snapshot=snapshot,
    )
    return compute_logistics_status(inputs, Thresholds.from_env(), _now_ns())


@pytest.mark.parametrize("cm_status", [
    "CONFIG_STATUS_MAJOR_DISCREPANCY",
    "CONFIG_STATUS_NOT_MISSION_CAPABLE",
])
def test_a_capability_only_asset_is_unspecified_not_green(cm_status):
    # No "no telemetry" factor is raised for it, so the configuration factor
    # is the only one; but the capability feed's age is not judged.
    status = _capability_only(cm_status)
    assert status.overall_severity == ls.LOGISTICS_SEVERITY_DEGRADED
    assert _factor_ids(status) == {"cm.overall_status"}
    assert _state_name(status) == UNSPECIFIED


def test_a_capability_only_asset_with_low_ammo_is_with_other_factors():
    # Another factor is known not OK, whatever the feed's age.
    status = _capability_only("CONFIG_STATUS_NOT_MISSION_CAPABLE", ammo=1)
    assert "inventory.MRAD_Interceptor" in _factor_ids(status)
    assert _state_name(status) == WITH_OTHERS


def test_a_capability_only_asset_in_compliance_is_none():
    assert _state_name(_capability_only("CONFIG_STATUS_IN_COMPLIANCE")) == NONE


def test_no_telemetry_and_no_capability_feed_is_with_other_factors():
    # Nothing observed at all raises the "no telemetry" factor: that is a
    # factor not OK, not an input left unjudged.
    inputs = FusionInputs(
        asset_id=ASSET_ID, platform_variant=VARIANT,
        latest_telemetry=None, telemetry_windows=None,
        cm_state=_cm_state("CONFIG_STATUS_NOT_MISSION_CAPABLE"),
    )
    status = compute_logistics_status(inputs, Thresholds.from_env(), _now_ns())
    assert _factor_ids(status) == {"cm.overall_status", "stale_inputs"}
    assert _state_name(status) == WITH_OTHERS


@pytest.mark.parametrize("cm_status", [
    "CONFIG_STATUS_MAJOR_DISCREPANCY",
    "CONFIG_STATUS_NOT_MISSION_CAPABLE",
])
def test_a_missing_fuel_reading_does_not_block_green(cm_status):
    # One reading absent from fresh telemetry raises no factor, so it does
    # not raise the severity and does not stop the state being green, the
    # same way. Only the configuration status and the telemetry's age have
    # to be judged.
    now = _now_ns()
    evt = _telemetry(fuel_value=85.0, sample_time_ns=now - 30_000_000_000)
    evt.sustainment.fluids.ClearField("fuel_remaining")
    inputs = FusionInputs(
        asset_id=ASSET_ID, platform_variant=VARIANT,
        latest_telemetry=evt, telemetry_windows=_windows(),
        cm_state=_cm_state(cm_status),
    )
    status = compute_logistics_status(inputs, Thresholds.from_env(), now)
    assert status.overall_severity == ls.LOGISTICS_SEVERITY_DEGRADED
    assert _factor_ids(status) == {"cm.overall_status"}
    assert _state_name(status) == GREEN


@pytest.mark.parametrize("cm_status,fuel,want_severity,want_factors,want_state", [
    ("CONFIG_STATUS_NOT_MISSION_CAPABLE", 85.0, ls.LOGISTICS_SEVERITY_DEGRADED,
     {"cm.overall_status": ls.LOGISTICS_SEVERITY_DEGRADED}, GREEN),
    ("CONFIG_STATUS_MAJOR_DISCREPANCY", 1.0, ls.LOGISTICS_SEVERITY_CRITICAL,
     {"cm.overall_status": ls.LOGISTICS_SEVERITY_DEGRADED,
      "fuel": ls.LOGISTICS_SEVERITY_CRITICAL}, WITH_OTHERS),
    ("CONFIG_STATUS_IN_COMPLIANCE", 85.0, ls.LOGISTICS_SEVERITY_OK, {}, NONE),
])
def test_the_state_adds_no_severity(cm_status, fuel, want_severity,
                                    want_factors, want_state):
    # overall_severity and the factors are what they were: the state is
    # derived from them, never fed back into them. Each case names its
    # severity and factors outright, so a change that moved both the
    # factors and the overall severity together still fails here.
    status = _status(cm_status, fuel=fuel)
    assert status.overall_severity == want_severity
    assert {f.factor_id: f.severity for f in status.constraining_factors} == want_factors
    assert _state_name(status) == want_state


# ---------------------------------------------------------------------------
# The pure rule, on hand-made factor lists.
# ---------------------------------------------------------------------------
def _factor(factor_id: str, severity: int) -> ls.ConstrainingFactor:
    return ls.ConstrainingFactor(factor_id=factor_id, severity=severity)


_CM_DEGRADED = ("cm.overall_status", ls.LOGISTICS_SEVERITY_DEGRADED)


@pytest.mark.parametrize("factors,configuration_judged,staleness_judged,want", [
    ([], True, True, NONE),
    ([("fuel", ls.LOGISTICS_SEVERITY_CRITICAL)], True, True, NONE),
    ([_CM_DEGRADED], True, True, GREEN),
    # Another factor at OK does not stop the asset being green in operation.
    ([_CM_DEGRADED, ("fuel", ls.LOGISTICS_SEVERITY_OK)], True, True, GREEN),
    ([_CM_DEGRADED, ("fuel", ls.LOGISTICS_SEVERITY_DEGRADED)], True, True, WITH_OTHERS),
    # An unset severity on another factor is not OK.
    ([_CM_DEGRADED, ("fuel", ls.LOGISTICS_SEVERITY_UNSPECIFIED)], True, True, WITH_OTHERS),
    # The configuration status was not judged: unknown, whatever the factors.
    ([], False, True, UNSPECIFIED),
    ([("fuel", ls.LOGISTICS_SEVERITY_CRITICAL)], False, True, UNSPECIFIED),
    # Staleness was not judged: it stops green only.
    ([_CM_DEGRADED], True, False, UNSPECIFIED),
    ([_CM_DEGRADED, ("fuel", ls.LOGISTICS_SEVERITY_OK)], True, False, UNSPECIFIED),
    ([_CM_DEGRADED, ("fuel", ls.LOGISTICS_SEVERITY_DEGRADED)], True, False, WITH_OTHERS),
    ([], True, False, NONE),
])
def test_configuration_discrepancy_state_rule(factors, configuration_judged,
                                              staleness_judged, want):
    got = rules._configuration_discrepancy_state(
        [_factor(fid, sev) for fid, sev in factors],
        configuration_judged=configuration_judged,
        staleness_judged=staleness_judged)
    assert ls.ConfigurationDiscrepancyState.Name(got) == want


def test_the_rule_looks_for_the_factor_the_cap_raises():
    # The rule and _eval_cm_state name the factor from one constant, so a
    # rename of the factor cannot leave the rule looking for the old name.
    factor = rules._eval_cm_state(
        FusionInputs(ASSET_ID, VARIANT, None, None,
                     _cm_state("CONFIG_STATUS_NOT_MISSION_CAPABLE")),
        Thresholds.from_env())
    assert factor is not None
    assert factor.factor_id == rules.CM_FACTOR_ID
    assert factor.severity == ls.LOGISTICS_SEVERITY_DEGRADED


# ---------------------------------------------------------------------------
# Publishing: a change in the state is published even when the severity
# holds. Drives the workflow handlers on a stub ObjectContext (the same
# minimal stand-in test_provenance_ownership.py uses).
# ---------------------------------------------------------------------------
class _StubCtx:
    def __init__(self, key: str, now_ns: int):
        self._key = key
        self._now_ns = now_ns
        self._state: dict[str, object] = {}

    def key(self) -> str:
        return self._key

    def time(self):
        return datetime.fromtimestamp(self._now_ns / 1_000_000_000, tz=timezone.utc)

    async def get(self, name: str, type_hint=None):
        return self._state.get(name)

    def set(self, name: str, value) -> None:
        self._state[name] = value

    def clear(self, name: str) -> None:
        self._state.pop(name, None)

    async def run(self, label: str, fn):
        return fn()

    def object_send(self, handler, *, key, arg, send_delay=None):
        pass


@pytest.fixture
def published():
    from workflows import asset_logistics
    out: list[ls.AssetLogisticsStatusUpdate] = []

    def stub_publish(topic: str, key: str, value: bytes) -> None:
        if topic == "asset-logistics-status":
            out.append(ls.AssetLogisticsStatusUpdate.FromString(value))

    asset_logistics.set_kafka_publisher(stub_publish)
    asset_logistics.set_declared_load({"asset": {}, "variant": {}})
    asset_logistics.set_thresholds(Thresholds())
    yield out


def _send_telemetry(ctx: _StubCtx, fuel: float) -> None:
    from workflows.asset_logistics import on_proprietary_update
    evt = _telemetry(fuel_value=fuel, sample_time_ns=ctx._now_ns - 30_000_000_000)
    asyncio.run(on_proprietary_update(ctx, evt.SerializeToString()))


def _send_cm(ctx: _StubCtx, cm_status: str) -> None:
    from workflows.asset_logistics import on_cm_state_change
    asyncio.run(on_cm_state_change(ctx, MessageToDict(_cm_state(cm_status))))


def _names(updates: list[ls.AssetLogisticsStatusUpdate]) -> list[tuple[str, str]]:
    return [(ls.LogisticsSeverity.Name(u.status.overall_severity),
             ls.ConfigurationDiscrepancyState.Name(u.status.configuration_discrepancy))
            for u in updates]


def test_a_state_change_at_the_same_severity_is_published(published):
    ctx = _StubCtx(ASSET_ID, _now_ns())
    _send_cm(ctx, "CONFIG_STATUS_NOT_MISSION_CAPABLE")
    _send_telemetry(ctx, 85.0)
    del published[:]

    # Fuel drops into DEGRADED: the severity stays DEGRADED, the state moves
    # from operationally green to with other factors.
    _send_telemetry(ctx, 25.0)
    assert _names(published) == [("LOGISTICS_SEVERITY_DEGRADED", WITH_OTHERS)]
    update = published[-1]
    assert not update.is_transition, "the severity did not change"
    assert not update.is_initial
    assert update.previous_severity == ls.LOGISTICS_SEVERITY_DEGRADED

    # Fuel recovers: the same severity again, and the state moves back.
    _send_telemetry(ctx, 85.0)
    assert _names(published) == [("LOGISTICS_SEVERITY_DEGRADED", WITH_OTHERS),
                                 ("LOGISTICS_SEVERITY_DEGRADED", GREEN)]
    assert published[-1].status.status_revision == update.status.status_revision + 1


def test_no_change_in_severity_or_state_stays_quiet(published):
    ctx = _StubCtx(ASSET_ID, _now_ns())
    _send_cm(ctx, "CONFIG_STATUS_NOT_MISSION_CAPABLE")
    _send_telemetry(ctx, 25.0)
    del published[:]

    _send_telemetry(ctx, 26.0)
    _send_cm(ctx, "CONFIG_STATUS_NOT_MISSION_CAPABLE")
    assert published == []


def test_a_status_published_before_the_state_existed_is_republished_once(published):
    # An asset whose last publish predates the field has a stored severity
    # and no stored state: what it published carried the field unset. Its
    # next recompute publishes the named state once, then goes quiet.
    from workflows.asset_logistics import _KEY_LAST_CONFIG_DISCREPANCY
    ctx = _StubCtx(ASSET_ID, _now_ns())
    _send_cm(ctx, "CONFIG_STATUS_IN_COMPLIANCE")
    _send_telemetry(ctx, 85.0)
    ctx.clear(_KEY_LAST_CONFIG_DISCREPANCY)
    del published[:]

    _send_telemetry(ctx, 85.0)
    assert _names(published) == [("LOGISTICS_SEVERITY_OK", NONE)]
    _send_telemetry(ctx, 85.0)
    assert len(published) == 1


# ---------------------------------------------------------------------------
# The stored state follows what was published, not what was computed. It is
# written after the publish, so a publish that fails or is held back leaves
# it as it was, and the next recompute still sees the change.
# ---------------------------------------------------------------------------
@pytest.fixture
def broker(published):
    """The `published` stub, with a switch that makes the publish fail."""
    from workflows import asset_logistics
    switch = {"down": False}

    def publish(topic: str, key: str, value: bytes) -> None:
        if switch["down"]:
            raise ConnectionError("broker unreachable")
        if topic == "asset-logistics-status":
            published.append(ls.AssetLogisticsStatusUpdate.FromString(value))

    asset_logistics.set_kafka_publisher(publish)
    return switch


def _send_telemetry_from(ctx: _StubCtx, fuel: float, edge_id: str) -> None:
    from workflows.asset_logistics import on_proprietary_update
    evt = _telemetry(fuel_value=fuel, sample_time_ns=ctx._now_ns - 30_000_000_000)
    evt.provenance.edge_id = edge_id
    asyncio.run(on_proprietary_update(ctx, evt.SerializeToString()))


def test_a_failed_publish_leaves_the_stored_state_so_the_next_input_sends_it(
        published, broker):
    from workflows.asset_logistics import _KEY_LAST_CONFIG_DISCREPANCY
    ctx = _StubCtx(ASSET_ID, _now_ns())
    _send_cm(ctx, "CONFIG_STATUS_NOT_MISSION_CAPABLE")
    _send_telemetry(ctx, 85.0)
    assert _names(published)[-1] == ("LOGISTICS_SEVERITY_DEGRADED", GREEN)
    del published[:]

    # Fuel drops: the state moves at the same severity, and the publish fails.
    broker["down"] = True
    with pytest.raises(ConnectionError):
        _send_telemetry(ctx, 25.0)
    assert published == []
    assert ctx._state[_KEY_LAST_CONFIG_DISCREPANCY] == (
        ls.CONFIGURATION_DISCREPANCY_STATE_OPERATIONALLY_GREEN)

    # The next input computes the same status. The stored state is still the
    # one last published, so the change goes out now, once.
    broker["down"] = False
    _send_telemetry(ctx, 25.0)
    assert _names(published) == [("LOGISTICS_SEVERITY_DEGRADED", WITH_OTHERS)]
    _send_telemetry(ctx, 25.0)
    assert len(published) == 1


def test_the_timer_publishes_the_state_and_a_failed_tick_leaves_it_stored(
        published, broker):
    from workflows.asset_logistics import on_timer
    ctx = _StubCtx(ASSET_ID, _now_ns())
    _send_cm(ctx, "CONFIG_STATUS_NOT_MISSION_CAPABLE")
    _send_telemetry(ctx, 85.0)
    del published[:]

    # No input arrives and the telemetry ages past the staleness limit: the
    # severity holds at DEGRADED and the state moves, on the timer alone.
    stale_ns = Thresholds().stale_input_seconds * 2 * 1_000_000_000
    ctx._now_ns += stale_ns
    broker["down"] = True
    with pytest.raises(ConnectionError):
        asyncio.run(on_timer(ctx, {}))
    assert published == []

    # The next input is the same configuration status again, so nothing but
    # the stored state can tell this recompute the state has moved.
    broker["down"] = False
    _send_cm(ctx, "CONFIG_STATUS_NOT_MISSION_CAPABLE")
    assert _names(published) == [("LOGISTICS_SEVERITY_DEGRADED", WITH_OTHERS)]

    # A tick that publishes carries the state too.
    ctx._now_ns += stale_ns
    asyncio.run(on_timer(ctx, {}))
    assert _names(published)[-1] == ("LOGISTICS_SEVERITY_DEGRADED", WITH_OTHERS)
    assert len(published) == 2


@pytest.fixture
def edge_02_has_its_own_stack(published):
    from workflows import asset_logistics
    asset_logistics.set_thresholds(Thresholds(other_stack_ids=frozenset({"edge-02"})))
    yield
    asset_logistics.set_thresholds(Thresholds())


def test_a_held_asset_publishes_the_change_once_the_hold_ends(
        published, broker, edge_02_has_its_own_stack):
    ctx = _StubCtx(ASSET_ID, _now_ns())
    _send_cm(ctx, "CONFIG_STATUS_NOT_MISSION_CAPABLE")
    _send_telemetry_from(ctx, 85.0, "edge-01")
    assert _names(published) == [("LOGISTICS_SEVERITY_DEGRADED", GREEN)]
    del published[:]

    # The asset's ingest moves to a node with its own stack: this fusion
    # holds, and the state moves while it does.
    _send_telemetry_from(ctx, 25.0, "edge-02")
    assert published == []

    # The ingest comes back. The status is the one computed while held; the
    # change goes out now, once.
    _send_telemetry_from(ctx, 25.0, "edge-01")
    assert _names(published) == [("LOGISTICS_SEVERITY_DEGRADED", WITH_OTHERS)]
    _send_telemetry_from(ctx, 25.0, "edge-01")
    assert len(published) == 1
