import unittest
from unittest.mock import MagicMock

from pylutron import Lutron, Blind, LutronXmlDbParser, Motor, Shade, Output

from typing import cast


VENETIAN_BLINDS_XML = """
<Lutron>
    <GUID>12345678-ABCD-1234-ABCD-1234567890AB</GUID>
    <Areas>
        <Area Name="Project">
            <Areas>
                <Area Name="Bedroom" IntegrationID="1">
                    <Outputs>
                        <Output Name="Venetian" IntegrationID="20" OutputType="VENETIAN_BLIND" Wattage="0" UUID="3001" />
                        <Output Name="Venetian Typo" IntegrationID="21" OutputType="VENETIATIAN_BLIND" Wattage="0" UUID="3002" />
                    </Outputs>
                </Area>
            </Areas>
        </Area>
    </Areas>
</Lutron>
"""


class TestBlind(unittest.TestCase):
    """Tests for the Blind output entity.

    Venetian blinds share the raise/lower/stop position actions with shades
    and add tilt actions: 9 to set (or query) the tilt level, 11 to start
    raising the tilt, 12 to start lowering the tilt, and 13 to stop the tilt.
    """

    def setUp(self) -> None:
        self.lutron = Lutron("1.1.1.1", "user", "pass")
        self.lutron._conn = MagicMock()
        self.lutron.register_id = MagicMock()  # type: ignore[method-assign]
        self.blind = Blind(self.lutron, "Venetian", 0, "VENETIAN_BLIND", 20, "3001")
        self.send = cast(MagicMock, self.lutron._conn.send)

    def test_start_raise_emits_action_2(self) -> None:
        self.blind.start_raise()
        self.send.assert_called_with('#OUTPUT,20,2')

    def test_start_lower_emits_action_3(self) -> None:
        self.blind.start_lower()
        self.send.assert_called_with('#OUTPUT,20,3')

    def test_stop_emits_action_4(self) -> None:
        self.blind.stop()
        self.send.assert_called_with('#OUTPUT,20,4')

    def test_set_tilt_emits_action_9(self) -> None:
        self.blind.set_tilt(50.0)
        self.send.assert_called_with('#OUTPUT,20,9,50.00')

    def test_tilt_setter_emits_action_9(self) -> None:
        self.blind.tilt = 25.0
        self.send.assert_called_with('#OUTPUT,20,9,25.00')

    def test_set_tilt_skips_unchanged(self) -> None:
        self.blind._tilt = 50.0
        self.blind.set_tilt(50.0)
        self.send.assert_not_called()

    def test_start_raise_tilt_emits_action_11(self) -> None:
        self.blind.start_raise_tilt()
        self.send.assert_called_with('#OUTPUT,20,11')

    def test_start_lower_tilt_emits_action_12(self) -> None:
        self.blind.start_lower_tilt()
        self.send.assert_called_with('#OUTPUT,20,12')

    def test_stop_tilt_emits_action_13(self) -> None:
        self.blind.stop_tilt()
        self.send.assert_called_with('#OUTPUT,20,13')

    def test_last_tilt_cached(self) -> None:
        self.assertEqual(self.blind.last_tilt(), 0.0)
        self.blind._tilt = 42.0
        self.assertEqual(self.blind.last_tilt(), 42.0)

    def test_handle_update_tracks_tilt(self) -> None:
        handled = self.blind.handle_update(['9', '60.00'])
        self.assertTrue(handled)
        self.assertEqual(self.blind.last_tilt(), 60.0)

    def test_handle_update_falls_back_to_level(self) -> None:
        handled = self.blind.handle_update(['1', '80.00'])
        self.assertTrue(handled)
        self.assertEqual(self.blind.last_level(), 80.0)

    def test_handle_update_rejects_unknown_action(self) -> None:
        self.assertFalse(self.blind.handle_update(['7', '1']))


class TestBlindParser(unittest.TestCase):
    def setUp(self) -> None:
        self.lutron = Lutron('localhost', 'user', 'pass')

    def test_parse_venetian_blind_output(self) -> None:
        parser = LutronXmlDbParser(self.lutron, VENETIAN_BLINDS_XML)
        self.assertTrue(parser.parse())
        area = parser.areas[0]

        outputs_by_id = {o.id: o for o in area.outputs}
        blind = outputs_by_id[20]
        self.assertIsInstance(blind, Blind)
        self.assertNotIsInstance(blind, (Motor, Shade))
        self.assertEqual(blind.type, 'VENETIAN_BLIND')

    def test_parse_misspelled_venetian_blind_output(self) -> None:
        parser = LutronXmlDbParser(self.lutron, VENETIAN_BLINDS_XML)
        parser.parse()
        area = parser.areas[0]

        outputs_by_id = {o.id: o for o in area.outputs}
        blind = outputs_by_id[21]
        self.assertIsInstance(blind, Blind)
        self.assertEqual(blind.type, 'VENETIATIAN_BLIND')


if __name__ == '__main__':
    unittest.main()