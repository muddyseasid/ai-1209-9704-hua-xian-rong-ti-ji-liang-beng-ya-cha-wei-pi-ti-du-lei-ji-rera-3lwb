"""Unit tests for pack_clog_gate clogging threshold arbitration and outlier quarantine."""

from __future__ import annotations

import unittest
from decimal import Decimal

from spin_pump_reduce.denier_grad_sched import DecayWeightVector
from spin_pump_reduce.melt_scale_guard import MeltScaleGuard
from spin_pump_reduce.pack_clog_gate import ClogGateVersionError, PackClogGate
from spin_pump_reduce.pump_decimal_agg import PumpDecimalAggregator
from spin_pump_reduce.spin_version_store import SpinVersionStore
from spin_pump_reduce.spinneret_intake import PumpProbeReading


class TestPackClogGate(unittest.TestCase):
    def test_sustained_high_dp_triggers_replace_pack(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            gate = PackClogGate(store)
            rows = [
                PumpProbeReading("R1", "B1", "P01", 60, 0, 4.0, 28.0, 285.0, 0.64),
                PumpProbeReading("R2", "B1", "P01", 60, 1, 4.0, 28.2, 285.0, 0.64),
            ]
            red = agg.reduce_samples(guard.guard_batch(rows, "b-rep", rule=rule).samples, "b-rep", rule.version)
            decision = gate.evaluate(red, DecayWeightVector(), rule=rule)
            self.assertEqual(decision.overall_status, "REPLACE_REQUIRED")
            self.assertEqual(decision.replace_pack_slots, ("B1:P01",))
        finally:
            store.close()

    def test_outlier_spike_shard_is_quarantined_and_downweighted(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            gate = PackClogGate(store)
            rows = [
                PumpProbeReading("N1", "B1", "P01", 60, 0, 4.0, 18.6, 285.0, 0.64),
                PumpProbeReading("N2", "B1", "P02", 60, 1, 4.0, 18.7, 285.0, 0.64),
                PumpProbeReading("N3", "B1", "P03", 60, 2, 4.0, 18.4, 285.0, 0.64),
                PumpProbeReading("SP1", "B1", "P04", 60, 3, 4.0, 18.5, 285.0, 0.64),
                PumpProbeReading("SP2", "B1", "P04", 60, 4, 4.0, 35.0, 285.0, 0.64),
            ]
            red = agg.reduce_samples(guard.guard_batch(rows, "b-out", rule=rule).samples, "b-out", rule.version)
            decision = gate.evaluate(red, DecayWeightVector(), rule=rule)
            self.assertIn("B1:P04", decision.quarantined_slots)
            p4 = [v for v in decision.verdicts if v.pump_slot == "P04"][0]
            self.assertEqual(p4.downweight_factor, Decimal("0.1000"))
        finally:
            store.close()

    def test_gradual_tail_buildup_triggers_warn_watch_without_quarantine(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            gate = PackClogGate(store)
            rows = [
                PumpProbeReading("W1", "B1", "P01", 60, 0, 4.0, 23.8, 285.0, 0.64),
                PumpProbeReading("W2", "B1", "P01", 60, 1, 4.0, 23.9, 285.0, 0.64),
            ]
            red = agg.reduce_samples(guard.guard_batch(rows, "b-warn", rule=rule).samples, "b-warn", rule.version)
            decision = gate.evaluate(red, DecayWeightVector(), rule=rule)
            self.assertEqual(decision.overall_status, "ATTENTION_REQUIRED")
            self.assertEqual(decision.warn_slots, ("B1:P01",))
            self.assertEqual(decision.verdicts[0].downweight_factor, Decimal("1.0000"))
        finally:
            store.close()

    def test_all_masked_channel_reports_no_valid_samples(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            gate = PackClogGate(store)
            rows = [PumpProbeReading("M1", "B1", "P01", 60, 0, 4.0, 30.0, 285.0, 0.64, is_padding=True)]
            red = agg.reduce_samples(guard.guard_batch(rows, "b-mask", rule=rule).samples, "b-mask", rule.version)
            decision = gate.evaluate(red, DecayWeightVector(), rule=rule)
            self.assertEqual(decision.overall_status, "NOMINAL")
            self.assertEqual(decision.verdicts[0].action, "NO_VALID_SAMPLES")
        finally:
            store.close()

    def test_gate_rejects_stale_rule_version(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            v1 = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator()
            rows = [PumpProbeReading("S1", "B1", "P01", 60, 0, 4.0, 18.5, 285.0, 0.64)]
            red = agg.reduce_samples(guard.guard_batch(rows, "b-st", rule=v1).samples, "b-st", v1.version)
            store.publish_rule_version(1, {"warn_dp_z": "2.0"}, "v2")
            gate = PackClogGate(store)
            with self.assertRaises(ClogGateVersionError):
                gate.evaluate(red, DecayWeightVector(), rule=v1)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
