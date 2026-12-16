import unittest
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


if __name__ == '__main__':
    unittest.main()
