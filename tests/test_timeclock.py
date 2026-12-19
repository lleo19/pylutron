import unittest
from unittest.mock import MagicMock

from pylutron import Lutron, LutronException, LutronXmlDbParser

TIMECLOCK_XML = """<?xml version="1.0" encoding="UTF-8" ?>
<Project>
    <ProjectName ProjectName="Test Project" UUID="1" />
    <GUID>7ccee645777f46459a3d5216b6e54d5a</GUID>
    <Areas>
        <Area Name="Test Project" UUID="3" IntegrationID="0" OccupancyGroupAssignedToID="0" SortOrder="0">
            <Areas>
                <Area Name="Basement" UUID="100" IntegrationID="117" OccupancyGroupAssignedToID="0" SortOrder="0">
                    <Outputs>
                        <Output Name="Recessed Lights" UUID="600" IntegrationID="3" OutputType="AUTO_DETECT" Wattage="0" SortOrder="0" />
                    </Outputs>
                </Area>
            </Areas>
        </Area>
    </Areas>
    <Timeclocks>
        <Timeclock Name="Project Timeclock" UUID="22" IntegrationID="8" SortOrder="0" Type="0">
            <TimeclockModes>
                <TimeclockMode Name="Away" UUID="57" Index="0" Type="2" />
                <TimeclockMode Name="Normal" UUID="60" Index="2" Type="1" />
            </TimeclockModes>
            <TimeClockEvents>
                <TimeClockEvent Name="Basement RPS Off" UUID="33202" Type="Fixed" Time="13:01" EventNumber="13" ScheduleType="Weekly" Days="Sunday,Monday" Mode="HA Mode">
                    <Actions><Action Name="Press" ActionType="3"><Presets><Preset Name="Press" UUID="33203"><PresetAssignments><PresetAssignment UUID="33204" AssignmentName="OCCUPANCY_ACTIVE_STATE" AssignmentType="17"><IntegrationID>0</IntegrationID></PresetAssignment></PresetAssignments></Preset></Presets></Action></Actions>
                </TimeClockEvent>
                <TimeClockEvent Name="Basement RPS On" UUID="33215" Type="Fixed" Time="13:02" EventNumber="14" ScheduleType="Weekly" Days="Sunday,Monday" Mode="HA Mode">
                    <Actions><Action Name="Press" ActionType="3"><Presets><Preset Name="Press" UUID="33216"><PresetAssignments /></Preset></Presets></Action></Actions>
                </TimeClockEvent>
                <TimeClockEvent Name="Exterior Light On" UUID="6617" Type="Variable" VariableEvent="Sunset" EventNumber="5" ScheduleType="Weekly" Days="Sunday" Mode="Normal" />
            </TimeClockEvents>
        </Timeclock>
    </Timeclocks>
</Project>
"""


class TestTimeclockParsing(unittest.TestCase):
    def setUp(self) -> None:
        self.lutron = Lutron('localhost', 'user', 'pass')
        self.lutron._conn.send = MagicMock()  # type: ignore[method-assign]
        parser = LutronXmlDbParser(self.lutron, TIMECLOCK_XML)
        self.assertTrue(parser.parse())
        self.timeclock = parser.timeclocks[0]

    def test_timeclock_properties(self) -> None:
        self.assertEqual(self.timeclock.name, "Project Timeclock")
        self.assertEqual(self.timeclock.id, 8)
        self.assertEqual(len(self.timeclock.events), 3)

    def test_find_event_by_name(self) -> None:
        event = self.timeclock.find_event("Basement RPS Off")
        self.assertEqual(event['event_number'], 13)
        self.assertEqual(event['time'], "13:01")
        self.assertEqual(event['type'], "Fixed")

    def test_find_event_is_case_insensitive(self) -> None:
        event = self.timeclock.find_event("basement rps off")
        self.assertEqual(event['name'], "Basement RPS Off")

    def test_find_variable_event(self) -> None:
        event = self.timeclock.find_event("Exterior Light On")
        self.assertEqual(event['event_number'], 5)
        self.assertEqual(event['variable_event'], "Sunset")
        self.assertEqual(event['time'], "")

    def test_find_missing_event_raises(self) -> None:
        with self.assertRaises(LutronException):
            self.timeclock.find_event("No Such Event")

    def test_execute_event_sends_action_5(self) -> None:
        self.timeclock.execute_event("Basement RPS On")
        self.lutron._conn.send.assert_called_with('#TIMECLOCK,8,5,14')  # type: ignore[attr-defined]


    def test_set_event_enabled(self) -> None:
        self.timeclock.set_event_enabled("Basement RPS Off", False)
        self.lutron._conn.send.assert_called_with('#TIMECLOCK,8,6,13,2')  # type: ignore[attr-defined]
        self.timeclock.set_event_enabled("Basement RPS Off", True)
        self.lutron._conn.send.assert_called_with('#TIMECLOCK,8,6,13,1')  # type: ignore[attr-defined]

    def test_handle_update(self) -> None:
        self.assertTrue(self.timeclock.handle_update(['2', '05:32']))

    def test_lutron_timeclock_execute_event(self) -> None:
        self.lutron.timeclock_execute_event(8, 14)
        self.lutron._conn.send.assert_called_with('#TIMECLOCK,8,5,14')  # type: ignore[attr-defined]

    def test_lutron_timeclock_set_event_enabled(self) -> None:
        self.lutron.timeclock_set_event_enabled(8, 13, False)
        self.lutron._conn.send.assert_called_with('#TIMECLOCK,8,6,13,2')  # type: ignore[attr-defined]
        self.lutron.timeclock_set_event_enabled(8, 13, True)
        self.lutron._conn.send.assert_called_with('#TIMECLOCK,8,6,13,1')  # type: ignore[attr-defined]


class TestTimeclockDispatch(unittest.TestCase):
    def setUp(self) -> None:
        self.lutron = Lutron('localhost', 'user', 'pass')
        self.lutron._conn.send = MagicMock()  # type: ignore[method-assign]
        parser = LutronXmlDbParser(self.lutron, TIMECLOCK_XML)
        parser.parse()

    def test_recv_routes_timeclock_responses(self) -> None:
        # ~TIMECLOCK responses must be dispatched to the registered timeclock
        # rather than logged as an unknown command.
        self.lutron._recv('~TIMECLOCK,8,2,05:32')

    def test_load_xml_db_populates_lutron_timeclocks(self) -> None:
        import os
        import tempfile
        with tempfile.NamedTemporaryFile(suffix='.xml', delete=False) as f:
            f.write(TIMECLOCK_XML.encode())
            path = f.name
        try:
            lutron = Lutron('localhost', 'user', 'pass')
            lutron._conn.send = MagicMock()  # type: ignore[method-assign]
            self.assertTrue(lutron.load_xml_db(cache_path=path))
            self.assertEqual(len(lutron.timeclocks), 1)
            self.assertEqual(lutron.timeclocks[0].find_event("Basement RPS Off")['event_number'], 13)
        finally:
            os.unlink(path)


if __name__ == '__main__':
    unittest.main()
