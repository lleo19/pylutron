import unittest
from typing import Any
from pylutron import HVAC, Lutron, LutronXmlDbParser

HVAC_XML = """
<Lutron>
    <GUID>12345678-ABCD-1234-ABCD-1234567890AB</GUID>
    <HVACs>
        <HVAC Name="Downstairs" IntegrationID="42" UUID="9001"
              TemperatureUnits="1"
              AvailableOperatingModes="Off, Heat, Cool, Auto"
              AvailableFanModes="Auto, On, Low, Medium, High"
              AvailableMiscFeatures="Eco Mode"
              MinCoolSet="60" MaxCoolSet="99"
              MinHeatSet="40" MaxHeatSet="90"
              HeatCoolDelta="5" />
    </HVACs>
</Lutron>
"""


class TestHVACParser(unittest.TestCase):
    def setUp(self) -> None:
        self.lutron = Lutron('localhost', 'user', 'pass')
        parser = LutronXmlDbParser(self.lutron, HVAC_XML)
        self.assertTrue(parser.parse())
        self.hvacs = parser.hvacs

    def test_hvac_is_parsed_and_exposed(self) -> None:
        self.assertEqual(len(self.hvacs), 1)
        hvac = self.hvacs[0]
        self.assertIsInstance(hvac, HVAC)
        self.assertEqual(hvac.name, 'Downstairs')
        self.assertEqual(hvac.id, 42)
        self.assertEqual(hvac.uuid, '9001')

    def test_capability_properties(self) -> None:
        hvac = self.hvacs[0]
        self.assertEqual(
            hvac.avail_operating_modes, ['OFF', 'HEAT', 'COOL', 'AUTO']
        )
        self.assertEqual(
            hvac.avail_fan_modes, ['AUTO', 'ON', 'LOW', 'MEDIUM', 'HIGH']
        )
        self.assertEqual(hvac.temp_units, 'F')
        self.assertEqual(hvac.min_temp_cool, '60')
        self.assertEqual(hvac.max_temp_cool, '99')
        self.assertEqual(hvac.min_temp_heat, '40')
        self.assertEqual(hvac.max_temp_heat, '90')
        self.assertEqual(hvac.heat_cool_delta, '5')

    def test_defaults_for_missing_optional_attributes(self) -> None:
        xml = """
        <Lutron>
            <HVACs>
                <HVAC IntegrationID="1" />
            </HVACs>
        </Lutron>
        """
        lutron = Lutron('localhost', 'user', 'pass')
        parser = LutronXmlDbParser(lutron, xml)
        self.assertTrue(parser.parse())
        hvac = parser.hvacs[0]
        self.assertEqual(hvac.name, 'Unknown HVAC')
        self.assertEqual(hvac.id, 1)
        self.assertEqual(hvac.temp_units, 'C')
        self.assertEqual(hvac.heat_cool_delta, 3)


class TestHVACUpdates(unittest.TestCase):
    def setUp(self) -> None:
        self.lutron = Lutron('localhost', 'user', 'pass')
        parser = LutronXmlDbParser(self.lutron, HVAC_XML)
        parser.parse()
        self.hvac = parser.hvacs[0]
        self.events = []
        self.hvac.subscribe(
            lambda obj, context, event, params: self.events.append(
                (event, params)
            ),
            None,
        )
        self.sent = []
        self.lutron.send = lambda *args: self.sent.append(args)  # type: ignore[method-assign]

    def test_current_temp_event_updates_cache_and_dispatches(self) -> None:
        self.hvac.handle_update(['15', '21.5'])
        self.assertEqual(self.hvac.last_temp_c(), 21.5)
        self.assertEqual(self.events[-1][0], HVAC.Event.TEMP_CURRENT_C)
        self.assertEqual(self.events[-1][1]['current_temp_c'], 21.5)

    def test_operating_mode_event(self) -> None:
        # OperatingModes.COOL == 3
        self.hvac.handle_update(['3', '3'])
        self.assertEqual(self.hvac.last_mode(), 'COOL')
        self.assertEqual(self.events[-1][0], HVAC.Event.OPERATING_MODE)

    def test_fan_mode_event(self) -> None:
        # FanModes.HIGH == 5
        self.hvac.handle_update(['4', '5'])
        self.assertEqual(self.hvac.last_fan_mode(), 'HIGH')
        self.assertEqual(self.events[-1][0], HVAC.Event.FAN_MODE)

    def test_call_status_event(self) -> None:
        # CallStatus.COOLS1 == 6
        self.hvac.handle_update(['14', '6'])
        self.assertEqual(self.hvac.last_status(), 'COOLS1')
        self.assertEqual(self.events[-1][0], HVAC.Event.CALL_STATUS)

    def test_setpoint_setter_sends_execute(self) -> None:
        self.hvac.setpoint_cool_f = 72.0
        self.assertEqual(len(self.sent), 1)
        op, cmd, integ_id, action, heat, cool = self.sent[0]
        self.assertEqual(op, Lutron.OP_EXECUTE)
        self.assertEqual(cmd, HVAC._CMD_TYPE)
        self.assertEqual(integ_id, 42)
        self.assertEqual(action, str(HVAC.Event.TEMP_SETPOINTS_F.value))
        self.assertEqual(cool, '72.0')
        self.assertEqual(self.hvac.last_setpoint_cool_f(), 72.0)

    def test_setpoint_setters_send_255_for_unset_paired_param(self) -> None:
        # Lutron protocol: 255 means "leave the paired parameter unchanged";
        # sending 0 (the unset cache default) would be an out-of-range
        # setpoint and can make the repeater reject the command.
        self.hvac.setpoint_cool_f = 72.0
        self.assertEqual(self.sent[-1][4], '255')   # heat unset -> 255
        self.assertEqual(self.sent[-1][5], '72.0')  # cool as given
        self.hvac.setpoint_heat_f = 68.0
        self.assertEqual(self.sent[-1][4], '68.0')
        self.assertEqual(self.sent[-1][5], '72.0')  # cached cool echoed
        self.hvac.setpoint_cool_c = 22.0
        self.assertEqual(self.sent[-1][4], '255')   # heat C unset -> 255
        self.hvac.setpoint_heat_c = 20.0
        self.assertEqual(self.sent[-1][4], '20.0')
        self.assertEqual(self.sent[-1][5], '22.0')  # cached cool C echoed

    def test_mode_setter_sends_execute(self) -> None:
        self.hvac.current_mode = 'HEAT'
        self.assertEqual(len(self.sent), 1)
        op, cmd, integ_id, action, mode = self.sent[0]
        self.assertEqual(op, Lutron.OP_EXECUTE)
        self.assertEqual(mode, HVAC.OperatingModes.HEAT.value)
        self.assertEqual(self.hvac.last_mode(), 'HEAT')

    def test_fan_setter_sends_execute(self) -> None:
        self.hvac.current_fan = 'LOW'
        self.assertEqual(len(self.sent), 1)
        op, cmd, integ_id, action, mode = self.sent[0]
        self.assertEqual(op, Lutron.OP_EXECUTE)
        self.assertEqual(mode, HVAC.FanModes.LOW.value)
        self.assertEqual(self.hvac.last_fan_mode(), 'LOW')

    def test_eco_offset_event(self) -> None:
        self.hvac.handle_update(['6', '5'])
        self.assertEqual(self.hvac.last_eco_offset(), 5.0)
        self.assertEqual(self.events[-1][0], HVAC.Event.ECO_OFFSET)
        self.assertEqual(self.events[-1][1]['eco_offset'], 5.0)

    def test_sensor_status_event(self) -> None:
        # SensorStatus.MISSING_SENSOR == 2
        self.hvac.handle_update(['8', '2'])
        self.assertEqual(self.hvac.last_sensor_status(), 'MISSING_SENSOR')
        self.assertEqual(self.events[-1][0], HVAC.Event.SENSOR_STATUS)

    def test_system_mode_event(self) -> None:
        # SystemMode.AWAY == 2
        self.hvac.handle_update(['11', '2'])
        self.assertEqual(self.hvac.last_system_mode(), 'AWAY')
        self.assertEqual(self.events[-1][0], HVAC.Event.SYSTEM_MODE)

    def test_emergency_heat_events(self) -> None:
        # 1 = Not Available, 2 = Available
        self.hvac.handle_update(['13', '2'])
        self.assertTrue(self.hvac.last_emergency_heat_available())
        self.assertEqual(
            self.events[-1][0], HVAC.Event.EMERGENCY_HEAT_AVAILABLE)
        self.hvac.handle_update(['13', '1'])
        self.assertFalse(self.hvac.last_emergency_heat_available())

    def test_setpoints_f_no_eco_event(self) -> None:
        self.hvac.handle_update(['12', '65', '72'])
        self.assertEqual(self.hvac.last_setpoint_heat_f_no_eco(), 65.0)
        self.assertEqual(self.hvac.last_setpoint_cool_f_no_eco(), 72.0)
        self.assertEqual(
            self.events[-1][0], HVAC.Event.TEMP_SETPOINTS_F_NO_ECO)

    def test_setpoints_f_event_payload_includes_heat(self) -> None:
        self.hvac.handle_update(['2', '65', '72'])
        self.assertEqual(self.events[-1][0], HVAC.Event.TEMP_SETPOINTS_F)
        self.assertEqual(self.events[-1][1]['setpoint_heat_f'], 65.0)
        self.assertEqual(self.events[-1][1]['setpoint_cool_f'], 72.0)

    def test_schedule_event_and_day_assignment(self) -> None:
        # ~HVAC,42,9,1,2,08,00,SPC,SPH (cool setpoint precedes heat)
        self.hvac.handle_update(['9', '1', '2', '08', '00', '65', '78'])
        self.assertEqual(self.hvac.last_schedule_event(1, 2),
                         {'hour': 8, 'minute': 0,
                          'setpoint_cool': 65.0, 'setpoint_heat': 78.0})
        self.assertEqual(self.events[-1][0], HVAC.Event.SCHEDULE_EVENT)
        # ~HVAC,42,10,1,06 -> Monday and Tuesday active
        self.hvac.handle_update(['10', '1', '06'])
        self.assertEqual(self.hvac.last_schedule_day_assignment(1), 6)
        self.assertEqual(
            self.events[-1][0], HVAC.Event.SCHEDULE_DAY_ASSIGNMENT)
        self.assertIsNone(self.hvac.last_schedule_event(1, 3))
        self.assertIsNone(self.hvac.last_schedule_day_assignment(2))

    def test_fan_status_event_and_property(self) -> None:
        # Action 20 returns a raw number; hardware observed 0 on a
        # heating-only system.
        self.hvac.handle_update(['20', '1'])
        self.assertEqual(self.hvac.last_fan_status(), 1)
        self.assertEqual(self.events[-1][0], HVAC.Event.FAN_STATUS)
        self.assertEqual(self.events[-1][1]['fan_status'], 1)
        self.hvac.handle_update(['20', '0'])
        self.assertEqual(self.hvac.last_fan_status(), 0)

        def fake_send(op: str, cmd: str, integration_id: int, *args: Any) -> None:
            self.sent.append((op, cmd, integration_id, *args))
            if args[0] == str(HVAC.Event.FAN_STATUS.value):
                self.hvac.handle_update([args[0], '2'])

        self.lutron.send = fake_send  # type: ignore[method-assign]
        self.assertEqual(self.hvac.fan_status, 2)
        self.assertEqual(self.sent[-1],
                         (Lutron.OP_QUERY, HVAC._CMD_TYPE, 42, '20'))

    def test_single_setpoint_events_and_accessors(self) -> None:
        # Actions 18/19: (single setpoint, negative drift, positive drift)
        self.hvac.handle_update(['18', '63', '9', '9'])
        self.assertEqual(self.hvac.last_single_setpoint_f(), 63.0)
        self.assertEqual(self.hvac.last_negative_drift_f(), 9.0)
        self.assertEqual(self.hvac.last_positive_drift_f(), 9.0)
        self.assertEqual(self.events[-1][0], HVAC.Event.SINGLE_SETPOINT_F)
        self.hvac.handle_update(['19', '17.2', '5.0', '5.0'])
        self.assertEqual(self.hvac.last_single_setpoint_c(), 17.2)
        self.assertEqual(self.hvac.last_negative_drift_c(), 5.0)
        self.assertEqual(self.hvac.last_positive_drift_c(), 5.0)
        self.assertEqual(self.events[-1][0], HVAC.Event.SINGLE_SETPOINT_C)

    def test_single_setpoint_properties_query_controller(self) -> None:
        responses = {
            str(HVAC.Event.SINGLE_SETPOINT_F.value): ['18', '63', '9', '9'],
            str(HVAC.Event.SINGLE_SETPOINT_C.value): ['19', '17.2', '5', '5'],
        }

        def fake_send(op: str, cmd: str, integration_id: int, *args: Any) -> None:
            self.sent.append((op, cmd, integration_id, *args))
            if args[0] in responses:
                self.hvac.handle_update(responses[args[0]])

        self.lutron.send = fake_send  # type: ignore[method-assign]
        self.assertEqual(self.hvac.single_setpoint_f, 63.0)
        self.assertEqual(self.hvac.single_setpoint_c, 17.2)
        self.assertEqual([args[3] for args in self.sent], ['18', '19'])

    def test_malformed_handler_args_do_not_raise(self) -> None:
        # An undocumented enum value must not propagate out of handle_update
        # (it would tear down the reader thread).
        self.assertFalse(self.hvac.handle_update(['4', '99']))
        self.assertFalse(self.hvac.handle_update(['999', '1']))

    def test_eco_offset_property_queries_controller(self) -> None:
        def fake_send(op: str, cmd: str, integration_id: int, *args: Any) -> None:
            self.sent.append((op, cmd, integration_id, *args))
            if args[0] == str(HVAC.Event.ECO_OFFSET.value):
                self.hvac.handle_update([args[0], '5'])

        self.lutron.send = fake_send  # type: ignore[method-assign]
        self.assertEqual(self.hvac.eco_offset, 5.0)
        self.assertEqual(self.sent[0],
                         (Lutron.OP_QUERY, HVAC._CMD_TYPE, 42, '6'))

    def test_get_schedule_event_queries_controller(self) -> None:
        def fake_send(op: str, cmd: str, integration_id: int, *args: Any) -> None:
            self.sent.append((op, cmd, integration_id, *args))
            if args[0] == str(HVAC.Event.SCHEDULE_EVENT.value):
                self.hvac.handle_update(
                    ['9', '1', '2', '08', '00', '65', '78'])

        self.lutron.send = fake_send  # type: ignore[method-assign]
        self.assertEqual(self.hvac.get_schedule_event(1, 2),
                         {'hour': 8, 'minute': 0,
                          'setpoint_cool': 65.0, 'setpoint_heat': 78.0})
        self.assertEqual(self.sent[0],
                         (Lutron.OP_QUERY, HVAC._CMD_TYPE, 42, '9', '1', '2'))

    def test_get_schedule_day_assignment_queries_controller(self) -> None:
        def fake_send(op: str, cmd: str, integration_id: int, *args: Any) -> None:
            self.sent.append((op, cmd, integration_id, *args))
            if args[0] == str(HVAC.Event.SCHEDULE_DAY_ASSIGNMENT.value):
                self.hvac.handle_update(['10', '1', '06'])

        self.lutron.send = fake_send  # type: ignore[method-assign]
        self.assertEqual(self.hvac.get_schedule_day_assignment(1), 6)
        self.assertEqual(self.sent[0],
                         (Lutron.OP_QUERY, HVAC._CMD_TYPE, 42, '10', '1'))

    def test_get_only_properties_query_controller(self) -> None:
        responses = {
            str(HVAC.Event.SENSOR_STATUS.value): ['8', '1'],
            str(HVAC.Event.SYSTEM_MODE.value): ['11', '3'],
            str(HVAC.Event.EMERGENCY_HEAT_AVAILABLE.value): ['13', '2'],
            str(HVAC.Event.TEMP_SETPOINTS_F_NO_ECO.value): ['12', '65', '72'],
        }

        def fake_send(op: str, cmd: str, integration_id: int, *args: Any) -> None:
            self.sent.append((op, cmd, integration_id, *args))
            if args[0] in responses:
                self.hvac.handle_update(responses[args[0]])

        self.lutron.send = fake_send  # type: ignore[method-assign]
        self.assertEqual(self.hvac.sensor_status, 'ALL_SENSORS_ACTIVE')
        self.assertEqual(self.hvac.system_mode, 'GREEN')
        self.assertTrue(self.hvac.emergency_heat_available)
        self.assertEqual(self.hvac.setpoint_heat_f_no_eco, 65.0)
        self.assertEqual(self.hvac.setpoint_cool_f_no_eco, 72.0)
        self.assertEqual([args[3] for args in self.sent],
                         ['8', '11', '13', '12', '12'])

    def test_no_change_response_still_releases_waiters(self) -> None:
        # A response whose value equals the cached default (e.g. schedule
        # status SCHEDULE_UNAVAILABLE reported as 0) is not considered a
        # change by the handler, but it must still release the getter that
        # is blocked waiting for it; otherwise the query machinery stalls.
        responses = {
            str(HVAC.Event.SCHEDULE_STATUS.value): ['7', '0'],
            str(HVAC.Event.TEMP_CURRENT_F.value): ['1', '68'],
            str(HVAC.Event.OPERATING_MODE.value): ['3', '2'],
        }

        def fake_send(op: str, cmd: str, integration_id: int, *args: Any) -> None:
            self.sent.append((op, cmd, integration_id, *args))
            if str(args[0]) in responses:
                self.hvac.handle_update(responses[str(args[0])])

        self.lutron.send = fake_send  # type: ignore[method-assign]
        self.assertEqual(self.hvac.schedule_status, 'SCHEDULE_UNAVAILABLE')
        self.assertEqual(self.hvac.current_temp_f, 68)
        self.assertEqual(self.hvac.current_mode, 'HEAT')
        self.assertEqual([str(args[3]) for args in self.sent],
                         ['7', '1', '15', '3'])

    def test_unanswered_query_does_not_stall_future_queries(self) -> None:
        # Regression test for the Thermostat2 stall: when the controller
        # never answers a query, the timed-out waiter used to remain in
        # _RequestHelper's pending list forever, so every later request()
        # saw a pending query and no further queries were ever sent.
        self.lutron.send = lambda *args: self.sent.append(args)  # type: ignore[method-assign]
        self.assertEqual(self.hvac.schedule_status, 'SCHEDULE_UNAVAILABLE')
        self.assertEqual(self.hvac.current_mode, 'OFF')
        self.assertEqual(self.hvac.current_temp_f, 0)
        self.assertEqual([str(args[3]) for args in self.sent],
                         ['7', '3', '1', '15'])


if __name__ == '__main__':
    unittest.main()
