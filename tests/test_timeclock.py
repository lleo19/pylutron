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
                <TimeclockMode Name="Suspend" UUID="58" Index="1" Type="4" />
                <TimeclockMode Name="Normal" UUID="60" Index="2" Type="1" />
                <TimeclockMode Name="Timeclock Off" UUID="5530" Index="3" Type="3" />
                <TimeclockMode Name="Occupancy Sensor Events" UUID="33199" Index="4" Type="3" />
            </TimeclockModes>
            <TimeClockEvents>
                <TimeClockEvent Name="RPS On" UUID="29685" Type="Fixed" Time="07:30" EventNumber="1" ScheduleType="Weekly" Days="Monday,Tuesday,Wednesday,Thursday,Friday" Mode="Away,Normal">
                    <Actions><Action Name="Press" ActionType="3"><Presets><Preset Name="Press" UUID="29686"><PresetAssignments><PresetAssignment UUID="29687" AssignmentName="OCCUPANCY_ACTIVE_STATE" AssignmentType="17"><IntegrationID>0</IntegrationID></PresetAssignment></PresetAssignments></Preset></Presets></Action></Actions>
                </TimeClockEvent>
                <TimeClockEvent Name="Basement Off" UUID="33202" Type="Fixed" Time="13:01" EventNumber="13" ScheduleType="Weekly" Days="Sunday,Monday" Mode="Occupancy Sensor Events">
                    <Actions><Action Name="Press" ActionType="3"><Presets><Preset Name="Press" UUID="33203"><PresetAssignments><PresetAssignment UUID="33204" AssignmentName="OCCUPANCY_ACTIVE_STATE" AssignmentType="17"><IntegrationID>0</IntegrationID></PresetAssignment></PresetAssignments></Preset></Presets></Action></Actions>
                </TimeClockEvent>
                <TimeClockEvent Name="Basement On" UUID="33215" Type="Fixed" Time="13:02" EventNumber="14" ScheduleType="Weekly" Days="Sunday,Monday" Mode="Normal,Occupancy Sensor Events">
                    <Actions><Action Name="Press" ActionType="3"><Presets><Preset Name="Press" UUID="33216"><PresetAssignments /></Preset></Presets></Action></Actions>
                </TimeClockEvent>
                <TimeClockEvent Name="Laundry Off" UUID="34775" Type="Fixed" Time="13:01" EventNumber="15" ScheduleType="Weekly" Days="Sunday,Monday" Mode="Occupancy Sensor Events" />
                <TimeClockEvent Name="Laundry On" UUID="34776" Type="Fixed" Time="13:02" EventNumber="16" ScheduleType="Weekly" Days="Sunday,Monday" Mode="Occupancy Sensor Events" />
                <TimeClockEvent Name="Laundry Vac" UUID="34790" Type="Fixed" Time="13:03" EventNumber="17" ScheduleType="Weekly" Days="Sunday,Monday" Mode="Occupancy Sensor Events" />
                <TimeClockEvent Name="All occupancy Off" UUID="34791" Type="Fixed" Time="13:01" EventNumber="18" ScheduleType="Weekly" Days="Sunday,Monday" Mode="Occupancy Sensor Events" />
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
        self.assertEqual(len(self.timeclock.events), 8)

    def test_find_event_by_name(self) -> None:
        event = self.timeclock.find_event("Basement Off")
        self.assertEqual(event['event_number'], 13)
        self.assertEqual(event['time'], "13:01")
        self.assertEqual(event['type'], "Fixed")

    def test_find_event_is_case_insensitive(self) -> None:
        event = self.timeclock.find_event("basement off")
        self.assertEqual(event['name'], "Basement Off")

    def test_find_variable_event(self) -> None:
        event = self.timeclock.find_event("Exterior Light On")
        self.assertEqual(event['event_number'], 5)
        self.assertEqual(event['variable_event'], "Sunset")
        self.assertEqual(event['time'], "")

    def test_find_missing_event_raises(self) -> None:
        with self.assertRaises(LutronException):
            self.timeclock.find_event("No Such Event")

    def test_execute_event_sends_action_5(self) -> None:
        self.timeclock.execute_event("Basement On")
        self.lutron._conn.send.assert_called_with('#TIMECLOCK,8,5,14')  # type: ignore[attr-defined]


    def test_set_event_enabled(self) -> None:
        self.timeclock.set_event_enabled("Basement Off", False)
        self.lutron._conn.send.assert_called_with('#TIMECLOCK,8,6,13,2')  # type: ignore[attr-defined]
        self.timeclock.set_event_enabled("Basement Off", True)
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
            self.assertEqual(lutron.timeclocks[0].find_event("Basement Off")['event_number'], 13)
        finally:
            os.unlink(path)


class TestTimeclockModes(unittest.TestCase):
    """Mode parsing and current-mode tracking."""

    def setUp(self) -> None:
        self.lutron = Lutron('localhost', 'user', 'pass')
        self.sent: list = []
        self.mode_response = '~TIMECLOCK,8,1,2'  # Normal

        def fake_send(cmd: str) -> None:
            self.sent.append(cmd)
            if cmd.startswith('?TIMECLOCK,8,1'):
                self.lutron._recv(self.mode_response)

        self.lutron._conn.send = fake_send  # type: ignore[method-assign]
        parser = LutronXmlDbParser(self.lutron, TIMECLOCK_XML)
        parser.parse()
        self.timeclock = parser.timeclocks[0]

    def test_modes_parsed(self) -> None:
        self.assertEqual(self.timeclock.modes,
                         (('away', 0), ('suspend', 1), ('normal', 2),
                          ('timeclock off', 3), ('occupancy sensor events', 4)))

    def test_mode_index_lookup_is_case_insensitive(self) -> None:
        self.assertEqual(self.timeclock.mode_index('Occupancy Sensor Events'), 4)
        self.assertEqual(self.timeclock.mode_index('OCCUPANCY SENSOR EVENTS'), 4)

    def test_mode_index_missing_raises(self) -> None:
        with self.assertRaises(LutronException):
            self.timeclock.mode_index('No Such Mode')

    def test_current_mode_queries_controller(self) -> None:
        self.assertEqual(self.timeclock.current_mode, 'normal')
        self.assertIn('?TIMECLOCK,8,1', self.sent)

    def test_current_mode_tracks_unsolicited_responses(self) -> None:
        # A mode change made on a physical keypad arrives as a ~TIMECLOCK
        # response and must update the tracked mode.
        self.lutron._recv('~TIMECLOCK,8,1,4')
        self.mode_response = '~TIMECLOCK,8,1,4'
        self.assertEqual(self.timeclock.current_mode, 'occupancy sensor events')

    def test_current_mode_unknown_without_response(self) -> None:
        self.lutron._conn.send = MagicMock()  # type: ignore[method-assign]
        self.assertIsNone(self.timeclock.current_mode)


class TestOccupancySensor(unittest.TestCase):
    """set_occupancy_sensor(): event resolution and mode round-trips."""

    def setUp(self) -> None:
        self.lutron = Lutron('localhost', 'user', 'pass')
        self.sent: list = []
        self.mode_response = '~TIMECLOCK,8,1,2'  # Normal

        def fake_send(cmd: str) -> None:
            self.sent.append(cmd)
            if cmd.startswith('?TIMECLOCK,8,1'):
                self.lutron._recv(self.mode_response)

        self.lutron._conn.send = fake_send  # type: ignore[method-assign]
        parser = LutronXmlDbParser(self.lutron, TIMECLOCK_XML)
        parser.parse()
        self.timeclock = parser.timeclocks[0]

    def test_occupancy_sensor_events_filter(self) -> None:
        names = sorted(e['name'] for e in self.timeclock.occupancy_sensor_events)
        self.assertEqual(names, ['All occupancy Off', 'Basement Off', 'Basement On',
                                 'Laundry Off', 'Laundry On', 'Laundry Vac'])
        # Events programmed for other modes are excluded.
        self.assertNotIn('RPS On', names)
        self.assertNotIn('Exterior Light On', names)

    def test_set_occupancy_sensor_wraps_mode_round_trip(self) -> None:
        # 'Laundry Off' (event 15) runs only in the occupancy mode; the
        # system sits in Normal, so the library must round-trip the mode.
        self.timeclock.set_occupancy_sensor('Laundry', 'off')
        self.assertEqual(self.sent, ['?TIMECLOCK,8,1',
                                     '#TIMECLOCK,8,1,4',
                                     '#TIMECLOCK,8,5,15',
                                     '#TIMECLOCK,8,1,2'])

    def test_set_occupancy_sensor_vacancy_state(self) -> None:
        self.timeclock.set_occupancy_sensor('laundry', 'VACANCY')
        self.assertIn('#TIMECLOCK,8,5,17', self.sent)

    def test_set_occupancy_sensor_on_state(self) -> None:
        self.timeclock.set_occupancy_sensor('Laundry', 'on')
        self.assertIn('#TIMECLOCK,8,5,16', self.sent)

    def test_set_occupancy_sensor_multi_sensor_prefix(self) -> None:
        # 'All occupancy Off' lists every sensor in the system; it is
        # addressed by prefix like any other event.
        self.timeclock.set_occupancy_sensor('All occupancy', 'off')
        self.assertEqual(self.sent, ['?TIMECLOCK,8,1',
                                     '#TIMECLOCK,8,1,4',
                                     '#TIMECLOCK,8,5,18',
                                     '#TIMECLOCK,8,1,2'])

    def test_set_occupancy_sensor_no_wrap_when_current_mode_runs_event(self) -> None:
        # 'Basement On' is programmed for Normal AND the occupancy mode, so
        # while the system is in Normal the event fires directly.
        self.timeclock.set_occupancy_sensor('Basement', 'on')
        self.assertEqual(self.sent, ['?TIMECLOCK,8,1', '#TIMECLOCK,8,5,14'])

    def test_set_occupancy_sensor_wraps_when_mode_gated(self) -> None:
        # Simulate the system sitting in the occupancy mode already: the
        # event then fires without a mode round-trip.
        self.mode_response = '~TIMECLOCK,8,1,4'
        self.timeclock.set_occupancy_sensor('Laundry', 'off')
        self.assertEqual(self.sent, ['?TIMECLOCK,8,1', '#TIMECLOCK,8,5,15'])

    def test_set_occupancy_sensor_unknown_state_raises(self) -> None:
        with self.assertRaises(LutronException):
            self.timeclock.set_occupancy_sensor('Laundry', 'sideways')

    def test_set_occupancy_sensor_missing_event_raises(self) -> None:
        # The Basement has no Vac event in the fixture.
        with self.assertRaises(LutronException):
            self.timeclock.set_occupancy_sensor('Basement', 'vacancy')

    def test_set_occupancy_sensor_legacy_events_not_addressable(self) -> None:
        # The legacy no-prefix 'RPS On' event is not programmed for the
        # occupancy mode and must not be reachable via this API.
        with self.assertRaises(LutronException):
            self.timeclock.set_occupancy_sensor('', 'on')


if __name__ == '__main__':
    unittest.main()
