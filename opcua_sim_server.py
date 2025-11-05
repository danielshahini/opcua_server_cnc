#!/usr/bin/env python3
"""
OPC-UA Simulation Server — CNC Machining Center (asyncua)

Usage:
  python cnc_opcua_server.py --endpoint opc.tcp://localhost:4840 --ns urn:onepiece:cnc
"""

from __future__ import annotations
import argparse
import asyncio
import contextlib
import json
import math
import random
import signal
import time
from dataclasses import dataclass, field
from typing import Dict, List

from asyncua import ua, Server


# ---------------------- Utilities ----------------------

def pct_deviation(actual: float, target: float) -> float:
    if target == 0:
        return 0.0
    return abs((actual - target) / target) * 100.0


@dataclass
class DeviationTracker:
    history: Dict[str, List[float]] = field(default_factory=dict)
    maxlen: int = 3

    def push(self, key: str, dev: float):
        if key not in self.history:
            self.history[key] = []
        if dev >= 5.0:
            self.history[key].append(dev)
            if len(self.history[key]) > self.maxlen:
                self.history[key].pop(0)
        else:
            self.history[key].clear()

    def last_three_over_5(self, key: str) -> bool:
        arr = self.history.get(key, [])
        return len(arr) >= self.maxlen and all(d >= 5.0 for d in arr)


@dataclass
class OrderTargets:
    target_spindle_speed: float = 8500.0
    target_feed_rate: float = 1200.0
    target_surface_finish_ra: float = 0.8
    target_coolant_flow: float = 25.0
    target_cycle_time_s: float = 75.0


@dataclass
class MachineState:
    machine_name: str = "PrecisionCraft VMC-850 #3"
    serial_number: str = "VMC850-2023-003"
    plant: str = "Munich Precision Manufacturing"
    production_segment: str = "Aerospace Components"
    production_line: str = "5-Axis Machining Cell C"

    production_order: str = "PO-2024-AERO-0876"
    article: str = "ART-TB-7075-T6"
    quantity_target: int = 120
    targets: OrderTargets = field(default_factory=OrderTargets)

    spindle_speed: float = 8487.0
    feed_rate: float = 1198.5
    axis_x: float = 125.847
    axis_y: float = 89.234
    axis_z: float = -45.678
    surface_finish_ra: float = 0.75
    force_x: float = 245.7
    force_y: float = 189.3
    force_z: float = 567.8
    current_tool: int = 7
    tool_life_remaining_pct: float = 73.2
    coolant_flow: float = 24.8
    coolant_temp_c: float = 22.5
    target_program_line: int = 847

    good_parts_total: int = 2847
    bad_parts_total: int = 23
    total_parts_total: int = 2870
    good_parts_order: int = 67
    bad_parts_order: int = 2
    total_parts_order: int = 69

    machine_status: str = "Stopped"      # Stopped/Starting/Running/Stopping/Error/Maintenance
    machining_phase: str = "Setup"       # Setup/Roughing/Finishing/Inspection/Tool Change
    order_progress_pct: float = 57.5
    cycle_timer_s: float = 0.0


# ---------------------- Server ----------------------

class CNCSimServer:
    def __init__(self, endpoint: str, namespace_uri: str, cycle_period: float = 1.0):
        self.endpoint = endpoint
        self.namespace_uri = namespace_uri
        self.cycle_period = cycle_period
        self.server = Server()
        self.state = MachineState()
        self.targets = self.state.targets
        self.dev_tracker = DeviationTracker()
        self.alarm_log: List[Dict] = []
        self._running = False

    async def _setup_address_space(self):
        await self.server.init()
        self.server.set_endpoint(self.endpoint)
        self.server.set_server_name("OPC UA CNC Simulation Server")

        idx = await self.server.register_namespace(self.namespace_uri)
        objects = self.server.get_objects_node()
        cnc = await objects.add_object(idx, "CNC_Machining_Center")

        # --- Basic info
        self.var_name = await cnc.add_variable(idx, "MachineName", self.state.machine_name)
        await cnc.add_variable(idx, "MachineSerialNumber", self.state.serial_number)
        await cnc.add_variable(idx, "Plant", self.state.plant)
        await cnc.add_variable(idx, "ProductionSegment", self.state.production_segment)
        await cnc.add_variable(idx, "ProductionLine", self.state.production_line)

        # --- Production order
        self.var_po = await cnc.add_variable(idx, "ProductionOrder", self.state.production_order)
        self.var_article = await cnc.add_variable(idx, "Article", self.state.article)
        self.var_quantity = await cnc.add_variable(idx, "QuantityTarget", self.state.quantity_target)

        # --- Targets
        self.var_t_spindle = await cnc.add_variable(idx, "TargetSpindleSpeedRPM", self.targets.target_spindle_speed)
        self.var_t_feed = await cnc.add_variable(idx, "TargetFeedRate_mm_per_min", self.targets.target_feed_rate)
        self.var_t_finish = await cnc.add_variable(idx, "TargetSurfaceFinish_Ra_um", self.targets.target_surface_finish_ra)
        self.var_t_coolant = await cnc.add_variable(idx, "TargetCoolantFlow_L_per_min", self.targets.target_coolant_flow)
        self.var_t_cyc = await cnc.add_variable(idx, "TargetCycleTime_s", self.targets.target_cycle_time_s)

        # --- Actuals
        self.var_a_spindle = await cnc.add_variable(idx, "ActualSpindleSpeedRPM", self.state.spindle_speed)
        self.var_a_feed = await cnc.add_variable(idx, "ActualFeedRate_mm_per_min", self.state.feed_rate)
        self.var_x = await cnc.add_variable(idx, "X_AxisPosition_mm", self.state.axis_x)
        self.var_y = await cnc.add_variable(idx, "Y_AxisPosition_mm", self.state.axis_y)
        self.var_z = await cnc.add_variable(idx, "Z_AxisPosition_mm", self.state.axis_z)
        self.var_a_finish = await cnc.add_variable(idx, "ActualSurfaceFinish_Ra_um", self.state.surface_finish_ra)
        self.var_fx = await cnc.add_variable(idx, "CuttingForceX_N", self.state.force_x)
        self.var_fy = await cnc.add_variable(idx, "CuttingForceY_N", self.state.force_y)
        self.var_fz = await cnc.add_variable(idx, "CuttingForceZ_N", self.state.force_z)
        self.var_tool = await cnc.add_variable(idx, "CurrentToolNumber", self.state.current_tool)
        self.var_tool_life = await cnc.add_variable(idx, "ToolLifeRemaining_pct", self.state.tool_life_remaining_pct)
        self.var_coolant = await cnc.add_variable(idx, "ActualCoolantFlow_L_per_min", self.state.coolant_flow)
        self.var_coolant_temp = await cnc.add_variable(idx, "CoolantTemperature_C", self.state.coolant_temp_c)
        self.var_prog_line = await cnc.add_variable(idx, "CurrentProgramLine", self.state.target_program_line)

        # --- Status & Phase
        self.var_status = await cnc.add_variable(idx, "MachineStatus", self.state.machine_status)
        self.var_phase = await cnc.add_variable(idx, "MachiningPhase", self.state.machining_phase)

        # --- Counters
        self.var_good_total = await cnc.add_variable(idx, "GoodPartsTotal_pc", self.state.good_parts_total)
        self.var_bad_total = await cnc.add_variable(idx, "BadPartsTotal_pc", self.state.bad_parts_total)
        self.var_total_total = await cnc.add_variable(idx, "TotalPartsTotal_pc", self.state.total_parts_total)
        self.var_good_order = await cnc.add_variable(idx, "GoodPartsOrder_pc", self.state.good_parts_order)
        self.var_bad_order = await cnc.add_variable(idx, "BadPartsOrder_pc", self.state.bad_parts_order)
        self.var_total_order = await cnc.add_variable(idx, "TotalPartsOrder_pc", self.state.total_parts_order)
        self.var_order_progress = await cnc.add_variable(idx, "ProductionOrderProgress_pct", self.state.order_progress_pct)

        # --- Alarms
        alarms_obj = await cnc.add_object(idx, "Alarms")
        self.var_active_alarms = await alarms_obj.add_variable(idx, "ActiveAlarmsJSON", json.dumps([]))
        self.var_last_alarm = await alarms_obj.add_variable(idx, "LastAlarmJSON", "{}")

        # --- Make variables writable
        cnc_children = await cnc.get_children()
        alarm_children = await alarms_obj.get_children()
        for v in cnc_children + alarm_children:
            with contextlib.suppress(Exception):
                await v.set_writable()

        # --- Methods
        await cnc.add_method(idx, "StartMachine", self._m_start_machine, [], [ua.VariantType.String])
        await cnc.add_method(idx, "StopMachine", self._m_stop_machine, [], [ua.VariantType.String])
        await cnc.add_method(idx, "EnterMaintenance", self._m_enter_maintenance, [], [ua.VariantType.String])
        await cnc.add_method(
            idx, "LoadProductionOrder", self._m_load_order,
            [ua.VariantType.String, ua.VariantType.String, ua.VariantType.Int32,
             ua.VariantType.Double, ua.VariantType.Double, ua.VariantType.Double,
             ua.VariantType.Double, ua.VariantType.Double],
            [ua.VariantType.String]
        )
        await cnc.add_method(idx, "ResetCounters", self._m_reset_counters, [], [ua.VariantType.String])
        await cnc.add_method(idx, "ToolChange", self._m_tool_change, [ua.VariantType.Int32], [ua.VariantType.String])
        await cnc.add_method(idx, "HomeAxes", self._m_home_axes, [], [ua.VariantType.String])
        await cnc.add_method(idx, "LoadCNCProgram", self._m_load_program, [ua.VariantType.Int32], [ua.VariantType.String])

    # ---------------------- Methods ----------------------

    def _m_start_machine(self, parent, *args):
        if self.state.machine_status in ("Running", "Starting"):
            return ["Already running or starting"]
        self.state.machine_status = "Starting"
        asyncio.create_task(self._transition_to_running())
        return ["Starting"]

    async def _transition_to_running(self):
        await asyncio.sleep(2.0)
        self.state.machine_status = "Running"
        self.state.machining_phase = "Roughing"
        await self.var_status.write_value(self.state.machine_status)
        await self.var_phase.write_value(self.state.machining_phase)

    def _m_stop_machine(self, parent, *args):
        if self.state.machine_status in ("Stopped", "Stopping"):
            return ["Already stopped or stopping"]
        self.state.machine_status = "Stopping"
        asyncio.create_task(self._transition_to_stopped())
        return ["Stopping"]

    async def _transition_to_stopped(self):
        await asyncio.sleep(1.5)
        self.state.machine_status = "Stopped"
        self.state.machining_phase = "Setup"
        await self.var_status.write_value(self.state.machine_status)
        await self.var_phase.write_value(self.state.machining_phase)

    def _m_enter_maintenance(self, parent, *args):
        self.state.machine_status = "Maintenance"
        self.state.machining_phase = "Inspection"
        asyncio.create_task(self.var_status.write_value(self.state.machine_status))
        asyncio.create_task(self.var_phase.write_value(self.state.machining_phase))
        return ["Maintenance"]

    def _m_load_order(self, parent, order_no, article, qty, t_spindle, t_feed, t_finish, t_coolant, t_cyc):
        self.state.production_order = order_no
        self.state.article = article
        self.state.quantity_target = int(qty)
        self.targets = OrderTargets(float(t_spindle), float(t_feed), float(t_finish),
                                    float(t_coolant), float(t_cyc))
        self.state.good_parts_order = 0
        self.state.bad_parts_order = 0
        self.state.total_parts_order = 0
        self.state.order_progress_pct = 0.0
        self._sync_targets_to_nodes()
        return ["Order loaded"]

    def _m_reset_counters(self, parent, *args):
        self.state.good_parts_total = 0
        self.state.bad_parts_total = 0
        self.state.total_parts_total = 0
        self.state.good_parts_order = 0
        self.state.bad_parts_order = 0
        self.state.total_parts_order = 0
        self.state.order_progress_pct = 0.0
        self._sync_counters()
        return ["Counters reset"]

    def _m_tool_change(self, parent, tool_no: int):
        self.state.machining_phase = "Tool Change"

        async def _change():
            await asyncio.sleep(0.8)
            self.state.current_tool = int(tool_no)
            self.state.machining_phase = "Finishing"
            await self.var_tool.write_value(self.state.current_tool)
            await self.var_phase.write_value(self.state.machining_phase)

        asyncio.create_task(_change())
        return [f"Changing to tool {tool_no}"]

    def _m_home_axes(self, parent, *args):
        async def _home():
            self.state.machining_phase = "Setup"
            await self.var_phase.write_value(self.state.machining_phase)
            await asyncio.sleep(0.5)
            self.state.axis_x = self.state.axis_y = self.state.axis_z = 0.0
            await self.var_x.write_value(0.0)
            await self.var_y.write_value(0.0)
            await self.var_z.write_value(0.0)

        asyncio.create_task(_home())
        return ["Homing started"]

    def _m_load_program(self, parent, start_line: int):
        self.state.target_program_line = int(start_line)
        asyncio.create_task(self.var_prog_line.write_value(self.state.target_program_line))
        return [f"Program loaded at line {start_line}"]

    # ---------------------- Sync helpers ----------------------

    def _sync_targets_to_nodes(self):
        asyncio.create_task(self.var_t_spindle.write_value(self.targets.target_spindle_speed))
        asyncio.create_task(self.var_t_feed.write_value(self.targets.target_feed_rate))
        asyncio.create_task(self.var_t_finish.write_value(self.targets.target_surface_finish_ra))
        asyncio.create_task(self.var_t_coolant.write_value(self.targets.target_coolant_flow))
        asyncio.create_task(self.var_t_cyc.write_value(self.targets.target_cycle_time_s))
        asyncio.create_task(self.var_po.write_value(self.state.production_order))
        asyncio.create_task(self.var_article.write_value(self.state.article))
        asyncio.create_task(self.var_quantity.write_value(self.state.quantity_target))

    def _sync_actuals(self):
        tasks = [
            self.var_a_spindle.write_value(self.state.spindle_speed),
            self.var_a_feed.write_value(self.state.feed_rate),
            self.var_x.write_value(self.state.axis_x),
            self.var_y.write_value(self.state.axis_y),
            self.var_z.write_value(self.state.axis_z),
            self.var_a_finish.write_value(self.state.surface_finish_ra),
            self.var_fx.write_value(self.state.force_x),
            self.var_fy.write_value(self.state.force_y),
            self.var_fz.write_value(self.state.force_z),
            self.var_tool.write_value(self.state.current_tool),
            self.var_tool_life.write_value(self.state.tool_life_remaining_pct),
            self.var_coolant.write_value(self.state.coolant_flow),
            self.var_coolant_temp.write_value(self.state.coolant_temp_c),
            self.var_prog_line.write_value(self.state.target_program_line),
        ]
        for t in tasks:
            asyncio.create_task(t)

    def _sync_counters(self):
        tasks = [
            self.var_good_total.write_value(self.state.good_parts_total),
            self.var_bad_total.write_value(self.state.bad_parts_total),
            self.var_total_total.write_value(self.state.total_parts_total),
            self.var_good_order.write_value(self.state.good_parts_order),
            self.var_bad_order.write_value(self.state.bad_parts_order),
            self.var_total_order.write_value(self.state.total_parts_order),
            self.var_order_progress.write_value(self.state.order_progress_pct),
        ]
        for t in tasks:
            asyncio.create_task(t)

    # ---------------------- Alarms ----------------------

    def _emit_alarm(self, param: str, values: List[float], reason: str):
        alarm = {"timestamp": time.time(), "parameter": param,
                 "last_values": values[-3:], "reason": reason}
        self.alarm_log.append(alarm)
        asyncio.create_task(self.var_last_alarm.write_value(json.dumps(alarm)))
        asyncio.create_task(self.var_active_alarms.write_value(json.dumps(self.alarm_log[-10:])))

    def _clear_alarms_if_recovered(self):
        if self.state.machine_status == "Error" and all(len(v) == 0 for v in self.dev_tracker.history.values()):
            self.state.machine_status = "Running"
            asyncio.create_task(self.var_status.write_value(self.state.machine_status))

    def _check_alarms(self):
        checks = [
            ("SpindleSpeed", self.state.spindle_speed, self.targets.target_spindle_speed),
            ("FeedRate", self.state.feed_rate, self.targets.target_feed_rate),
            ("CoolantFlow", self.state.coolant_flow, self.targets.target_coolant_flow),
        ]
        for name, actual, target in checks:
            dev = pct_deviation(actual, target)
            self.dev_tracker.push(name, dev)
            if dev >= 15.0:
                self.state.machine_status = "Error"
                asyncio.create_task(self.var_status.write_value(self.state.machine_status))
                self._emit_alarm(name, [dev], ">15% deviation")
            elif self.dev_tracker.last_three_over_5(name):
                self.state.machine_status = "Error"
                asyncio.create_task(self.var_status.write_value(self.state.machine_status))
                self._emit_alarm(name, self.dev_tracker.history[name], ">5% deviation 3x")

        # Special alarms
        nominal_force = 0.02 * self.targets.target_feed_rate + 0.04 * (self.targets.target_spindle_speed / 100.0)
        if any(f > 1.5 * nominal_force * m for f, m in [
            (self.state.force_x, 1.0),
            (self.state.force_y, 0.75),
            (self.state.force_z, 2.2),
        ]):
            self.state.machine_status = "Error"
            asyncio.create_task(self.var_status.write_value(self.state.machine_status))
            self._emit_alarm("ToolBreakage",
                             [self.state.force_x, self.state.force_y, self.state.force_z],
                             "Cutting forces >150% nominal")

        if self.state.tool_life_remaining_pct < 10.0:
            self.state.machine_status = "Error"
            asyncio.create_task(self.var_status.write_value(self.state.machine_status))
            self._emit_alarm("ToolWear",
                             [self.state.tool_life_remaining_pct],
                             "Tool life <10%")

        if self.state.surface_finish_ra > self.targets.target_surface_finish_ra + 0.5:
            self.state.machine_status = "Error"
            asyncio.create_task(self.var_status.write_value(self.state.machine_status))
            self._emit_alarm("DimensionalTolerance",
                             [self.state.surface_finish_ra],
                             "Surface finish out of tolerance")

        self._clear_alarms_if_recovered()

    # ---------------------- Simulation & lifecycle ----------------------

    async def simulate(self):
        self._running = True
        t = 0.0
        part_cycle = max(5.0, min(120.0, self.targets.target_cycle_time_s))
        while self._running:
            await asyncio.sleep(self.cycle_period)
            t += self.cycle_period

            if self.state.machine_status not in ("Running", "Starting", "Stopping"):
                continue

            def jitter(scale: float) -> float:
                return (random.random() - 0.5) * scale

            self.state.spindle_speed += jitter(40)
            self.state.feed_rate += jitter(5)
            self.state.coolant_flow += jitter(0.2)
            self.state.coolant_temp_c += jitter(0.1)

            self.state.axis_x = 100 + 30 * math.sin(t * 0.3)
            self.state.axis_y = 90 + 15 * math.sin(t * 0.4 + 0.6)
            self.state.axis_z = -40 + 10 * math.sin(t * 0.5 + 1.1)

            base_force = 0.02 * self.state.feed_rate + 0.04 * (self.state.spindle_speed / 100.0)
            self.state.force_x = base_force + jitter(10)
            self.state.force_y = base_force * 0.75 + jitter(8)
            self.state.force_z = base_force * 2.2 + jitter(12)

            if self.state.machining_phase == "Finishing":
                self.state.surface_finish_ra = max(0.3, self.targets.target_surface_finish_ra - 0.05 + jitter(0.05))
            else:
                self.state.surface_finish_ra = max(0.4, self.targets.target_surface_finish_ra + 0.15 + jitter(0.1))

            self.state.tool_life_remaining_pct = max(0.0, self.state.tool_life_remaining_pct - 0.01)
            self.state.target_program_line += 1

            self._sync_actuals()
            self._check_alarms()

            self.state.cycle_timer_s += self.cycle_period
            if self.state.cycle_timer_s >= part_cycle:
                self.state.cycle_timer_s = 0.0
                is_good = random.random() > 0.03
                self.state.total_parts_total += 1
                self.state.total_parts_order += 1
                if is_good:
                    self.state.good_parts_total += 1
                    self.state.good_parts_order += 1
                else:
                    self.state.bad_parts_total += 1
                    self.state.bad_parts_order += 1

                if self.state.quantity_target > 0:
                    self.state.order_progress_pct = min(
                        100.0, (self.state.good_parts_order / self.state.quantity_target) * 100.0
                    )
                self._sync_counters()

    async def start(self):
        await self._setup_address_space()
        await self.server.start()
        print(f"✅ Server started at {self.endpoint}")

    async def stop(self):
        self._running = False
        await asyncio.sleep(0)
        with contextlib.suppress(Exception):
            await self.server.stop()
        print("🛑 Server stopped")


# ---------------------- Entrypoint ----------------------

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", default="opc.tcp://localhost:4840", help="OPC UA endpoint")
    parser.add_argument("--ns", default="urn:onepiece:cnc", help="Namespace URI")
    parser.add_argument("--period", type=float, default=1.0, help="Simulation period in seconds")
    args = parser.parse_args()

    server = CNCSimServer(endpoint=args.endpoint, namespace_uri=args.ns, cycle_period=args.period)
    await server.start()

    loop = asyncio.get_event_loop()
    stop_event = asyncio.Event()

    def _graceful(*_):
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _graceful)
        except NotImplementedError:
            signal.signal(sig, lambda *_: _graceful())

    sim_task = asyncio.create_task(server.simulate())
    await stop_event.wait()

    sim_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await sim_task
    await server.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
