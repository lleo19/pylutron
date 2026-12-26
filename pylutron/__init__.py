"""
Lutron RadioRA 2 module for interacting with the Main Repeater. Basic operations
for enumerating and controlling the loads are supported.

"""

from __future__ import annotations

__author__ = "Dima Zavin"
__copyright__ = "Copyright 2016, Dima Zavin"

from datetime import timedelta
from enum import Enum
import logging
import re
import socket
import threading
import time
from xml.etree import ElementTree as ET

import asyncio
import telnetlib3
from typing import Any, Callable, Dict, Type, List, Optional, Tuple, Union, TYPE_CHECKING, cast

_LOGGER = logging.getLogger(__name__)

# We brute force exception handling in a number of areas to ensure
# connections can be recovered
_EXPECTED_NETWORK_EXCEPTIONS = (
  BrokenPipeError,
  # OSError: [Errno 101] Network unreachable
  OSError,
  EOFError,
  TimeoutError,
  socket.timeout,
)

class LutronException(Exception):
  """Top level module exception."""
  pass


class LutronLoginError(LutronException):
  """Raised when login fails.

  Covers both genuine credential rejection (see LutronAuthenticationError) and
  transient login-time timeouts. The reconnect loop treats a bare
  LutronLoginError (a timeout) as retryable once we've connected before.
  """
  pass


class LutronAuthenticationError(LutronLoginError):
  """Raised when the controller rejects the username/password.

  Distinct from a login timeout (also a LutronLoginError): bad credentials
  never become valid by retrying, so the reconnect loop treats this as fatal
  even after an earlier successful connection.
  """
  pass


class LutronConnectionError(LutronException):
  """Raised when connection to the controller fails."""
  pass


class IntegrationIdExistsError(LutronException):
  """Asserted when there's an attempt to register a duplicate integration id."""
  pass


class ConnectionExistsError(LutronException):
  """Raised when a connection already exists (e.g. user calls connect() twice)."""
  pass


class InvalidSubscription(LutronException):
  """Raised when an invalid subscription is requested (e.g. calling
  Lutron.subscribe on an incompatible object."""
  pass


class LutronConnection(threading.Thread):
  """Encapsulates the connection to the Lutron controller."""
  USER_PROMPT = b'login: '
  PW_PROMPT = b'password: '
  PROMPT = re.compile(rb'([GQ]NET>|login: )')

  def __init__(self, host: str, user: str, password: str, recv_callback: Callable[[str], None], connection_factory: Any = telnetlib3.open_connection) -> None:
    """Initializes the lutron connection, doesn't actually connect."""
    threading.Thread.__init__(self)

    self._host = host
    self._user = user.encode('ascii')
    self._password = password.encode('ascii')
    self._reader: Optional[telnetlib3.TelnetReader] = None
    self._writer: Optional[telnetlib3.TelnetWriter] = None
    self._connected = False
    self._ever_connected = False
    self._lock = threading.Lock()
    self._connect_cond = threading.Condition(lock=self._lock)
    self._recv_cb = recv_callback
    self._connection_factory = connection_factory
    self._done = False
    self._loop = asyncio.new_event_loop()
    self._main_task: Optional[asyncio.Task[None]] = None
    self._exception: Optional[LutronException] = None

    self.daemon = True

  def connect(self) -> None:
    """Connects to the lutron controller.

    Returns once the initial connection has succeeded, or raises if it could
    not be established. Returning means we got connected at least once, not
    that the connection is up right now -- the session may already have dropped
    and be in the reconnect loop. That is the only guarantee available here,
    since the controller can close the session at any moment.
    """
    if self._connected or self.is_alive():
      raise ConnectionExistsError("Already connected")
    # After starting the thread we wait for it to post us
    # an event signifying that connection is established. This
    # ensures that the caller only resumes when we are fully connected.
    self.start()
    with self._lock:
      # _ever_connected, not _connected: a session that comes up and drops
      # before we reacquire the lock would otherwise leave the predicate false
      # in both terms, and we would wait forever. _ever_connected latches.
      self._connect_cond.wait_for(lambda: self._ever_connected or self._done)
      if not self._ever_connected and self._done:
        if self._exception:
          raise self._exception
        raise LutronConnectionError("Failed to connect to Lutron controller")

  def disconnect(self, timeout: float = 5.0) -> None:
    """Closes the connection and stops the reader thread.

    Idempotent, and safe to call from any thread. Blocks until the thread has
    exited or timeout seconds elapse, except when called from the reader thread
    itself (e.g. inside a receive callback), where shutdown is scheduled and
    this returns immediately rather than joining itself.

    Terminal: a LutronConnection that has been disconnected cannot be
    reconnected, because the underlying thread cannot be restarted. Callers
    that need a new session should construct a new Lutron.
    """
    with self._lock:
      self._done = True
      self._connect_cond.notify_all()
    if not self.is_alive():
      # Either never started, or already finished. Either way the loop is ours
      # to close, and join() would raise if the thread was never started.
      if not self._loop.is_closed():
        self._loop.close()
      return
    try:
      self._loop.call_soon_threadsafe(self._shutdown_on_loop)
    except RuntimeError:
      # The reader finished and run() closed the loop between the is_alive()
      # check above and this call. Nothing left to wake; checking is_closed()
      # first would only narrow that window, not remove it.
      pass
    if threading.current_thread() is self:
      # A receive callback asked us to disconnect. Shutdown is queued on our own
      # loop and will run as the task unwinds; joining ourselves would raise.
      return
    self.join(timeout)
    if self.is_alive():
      _LOGGER.warning("Reader thread did not exit within %.1fs", timeout)

  def _shutdown_on_loop(self) -> None:
    """Wakes the reader for shutdown. Runs on the reader thread's loop.

    Cancelling the task is what does the work: it unblocks a pending readline()
    and cuts short the reconnect backoff alike. Closing the writer first means
    the socket goes away even if the task is between awaits.
    """
    if self._writer:
      self._writer.close()
    if self._main_task is not None:
      self._main_task.cancel()

  def send(self, cmd: str) -> None:
    """Sends the specified command to the lutron controller.

    Must not hold self._lock.
    """
    _LOGGER.debug("Sending: %s" % cmd)
    with self._lock:
      if not self._connected:
        _LOGGER.debug("Ignoring send of '%s' because we are disconnected." % cmd)
        return
      asyncio.run_coroutine_threadsafe(self._send_coro(cmd), self._loop)

  async def _send_coro(self, cmd: Union[str, bytes]) -> None:
    """Coroutine to send data and drain."""
    if self._writer:
      try:
        if isinstance(cmd, str):
          cmd = cmd.encode('ascii')
        self._writer.write(cmd + b'\r\n')
        await self._writer.drain()
      except _EXPECTED_NETWORK_EXCEPTIONS:
        _LOGGER.exception("Error sending {!r}".format(cmd))
        with self._lock:
          self._disconnect_locked()

  async def _do_login(self) -> None:
    """Executes the login procedure (telnet) as well as setting up some
    connection defaults like turning off the prompt, etc."""
    _LOGGER.info("Starting login to %s" % self._host)
    self._reader, self._writer = await self._connection_factory(self._host, 23, connect_timeout=5, encoding=None)

    # Ensure we know that connection goes away somewhat quickly
    try:
      sock = self._writer.get_extra_info('socket')
      assert sock is not None
      sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
      # Some operating systems may not include TCP_KEEPIDLE (macOS, variants of Windows)
      if hasattr(socket, 'TCP_KEEPIDLE'):
        # Send keepalive probes after 60 seconds of inactivity
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 60)
      # Wait 10 seconds for an ACK
      sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10)
      # Send 3 probes before we give up
      sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)
    except OSError:
      _LOGGER.exception('error configuring socket')

    assert self._reader is not None
    assert self._writer is not None

    try:
      await asyncio.wait_for(self._reader.readuntil(LutronConnection.USER_PROMPT), timeout=5.0)
    except asyncio.TimeoutError:
      raise LutronLoginError("Timed out waiting for login prompt ('login: ')")

    self._writer.write(self._user + b'\r\n')
    await self._writer.drain()

    try:
      await asyncio.wait_for(self._reader.readuntil(LutronConnection.PW_PROMPT), timeout=5.0)
    except asyncio.TimeoutError:
      raise LutronLoginError("Timed out waiting for password prompt ('password: ')")

    self._writer.write(self._password + b'\r\n')
    await self._writer.drain()
    
    # If we get USER_PROMPT again, it means login failed
    try:
      # Wait for either the GNET/QNET prompt or the login prompt again
      res = await asyncio.wait_for(self._reader.readuntil_pattern(LutronConnection.PROMPT), timeout=10.0)
      if LutronConnection.USER_PROMPT in res:
        raise LutronAuthenticationError("Incorrect username or password")
    except asyncio.TimeoutError:
      _LOGGER.error("Timeout waiting for GNET or QNET prompt, checking if we are back at login")
      raise LutronLoginError("Timed out waiting for GNET/QNET prompt")

    await self._send_coro("#MONITORING,12,2")
    await self._send_coro("#MONITORING,255,2")
    await self._send_coro("#MONITORING,3,1")
    await self._send_coro("#MONITORING,4,1")
    await self._send_coro("#MONITORING,5,1")
    await self._send_coro("#MONITORING,6,1")
    await self._send_coro("#MONITORING,8,1")
    await self._send_coro("#MONITORING,17,1")

  def _disconnect_locked(self) -> None:
    """Closes the current connection. Assume self._lock is held."""
    was_connected = self._connected
    self._connected = False
    self._connect_cond.notify_all()
    if self._writer:
      self._writer.close()
    self._writer = None
    self._reader = None
    if was_connected:
      _LOGGER.warning("Disconnected")

  async def _main_loop(self) -> None:
    """Main body of the the thread function.

    This will maintain connection and receive remote status updates.
    """
    while not self._done:
      try:
        await self._do_login()
        with self._lock:
          self._connected = True
          self._ever_connected = True
          self._connect_cond.notify_all()
        _LOGGER.info("Connected")

        while not self._done:
          assert self._reader is not None
          line = await self._reader.readline()
          if not line:
            _LOGGER.warning("Connection closed by remote")
            break
          self._recv_cb(line.decode('ascii').rstrip())
      except LutronAuthenticationError as e:
        # Bad credentials never become valid by retrying, so give up whether or
        # not we've connected before.
        _LOGGER.exception("Authentication failed")
        self._exception = e
        self._done = True
      except LutronException as e:
        # Login timeouts (LutronLoginError) and other Lutron errors are
        # transient once we've connected at least once -- e.g. the controller
        # is slow to answer the login prompt right after a network blip. Only
        # give up if we have never successfully connected, matching the network
        # branch below; otherwise fall through to the reconnect sleep.
        _LOGGER.exception("Error during login")
        if not self._ever_connected:
          self._exception = e
          self._done = True
      except _EXPECTED_NETWORK_EXCEPTIONS as e:
        _LOGGER.exception("Network exception in main loop")
        # If we have never connected, don't try to reconnect
        if not self._ever_connected:
          self._exception = LutronConnectionError(str(e))
          self._done = True
      except Exception as e:
        _LOGGER.exception("Uncaught exception in main loop")
        if not self._ever_connected:
          self._exception = LutronException(str(e))
          self._done = True

      with self._lock:
        self._disconnect_locked()

      if not self._done:
        # don't spam reconnect. disconnect() cancels the task, so this does not
        # delay shutdown.
        await asyncio.sleep(5)

  async def _runner(self) -> None:
    """Wraps _main_loop so that disconnect() has a task it can cancel."""
    self._main_task = asyncio.current_task()
    try:
      await self._main_loop()
    except asyncio.CancelledError:
      _LOGGER.debug("Reader task cancelled during shutdown")

  def run(self) -> None:
    """Main entry point into our receive thread.

    It just wraps _main_loop() so we can catch exceptions.
    """
    _LOGGER.info("Started")
    asyncio.set_event_loop(self._loop)
    try:
      self._loop.run_until_complete(self._runner())
    except Exception:
      _LOGGER.exception("Uncaught exception in run")
      raise
    finally:
      # Anyone blocked in connect() must not wait on a thread that is gone.
      with self._lock:
        self._done = True
        self._connected = False
        self._connect_cond.notify_all()
      try:
        self._loop.run_until_complete(self._loop.shutdown_asyncgens())
      finally:
        self._loop.close()
        _LOGGER.info("Stopped")


class LutronXmlDbParser(object):
  """The parser for Lutron XML database.

  The database describes all the rooms (Area), keypads (Device), and switches
  (Output). We handle the most relevant features, but some things like LEDs,
  etc. are not implemented."""

  def __init__(self, lutron: Lutron, xml_db_str: Union[str, bytes]) -> None:
    """Initializes the XML parser, takes the raw XML data as string input."""
    self._lutron = lutron
    self._xml_db_str = xml_db_str
    self.areas: List[Area] = []
    self.timeclocks: List[Timeclock] = []
    self.hvacs: List[HVAC] = []
    self._occupancy_groups: Dict[str, OccupancyGroup] = {}
    self.project_name: Optional[str] = None

  def parse(self) -> bool:
    """Main entrypoint into the parser. It interprets and creates all the
    relevant Lutron objects and stuffs them into the appropriate hierarchy."""
    root = ET.fromstring(self._xml_db_str)
    # The structure is something like this:
    # <Areas>
    #   <Area ...>
    #     <DeviceGroups ...>
    #     <Scenes ...>
    #     <ShadeGroups ...>
    #     <Outputs ...>
    #     <Areas ...>
    #       <Area ...>

    # The GUID is unique to the repeater and is useful for constructing unique
    # identifiers that won't change over time.
    guid_xml = root.find('GUID')
    if guid_xml is not None and guid_xml.text:
      self._lutron.set_guid(guid_xml.text)

    # Parse Occupancy Groups
    # OccupancyGroups are referenced by entities in the rest of the XML.  The
    # current structure of the code expects to go from areas -> devices ->
    # other assets and attributes.  Here we index the groups to be bound to
    # Areas later.
    groups = root.find('OccupancyGroups')
    if groups is not None:
      for group_xml in groups.iter('OccupancyGroup'):
        group = self._parse_occupancy_group(group_xml)
        if group.group_number:
          self._occupancy_groups[group.group_number] = group
        else:
          _LOGGER.warning("Occupancy Group has no number.  XML: %s", group_xml)

    # Timeclocks are the repeater's internal schedules. They are defined
    # outside of the areas in the XML, similar to occupancy groups.
    timeclocks_xml = root.find('Timeclocks')
    if timeclocks_xml is not None:
      for timeclock_xml in timeclocks_xml.iter('Timeclock'):
        self.timeclocks.append(self._parse_timeclock(timeclock_xml))

    # First area is useless, it's the top-level project area that defines the
    # "house". It contains the real nested Areas tree, which is the one we want.
    areas_xml = root.find('Areas')
    if areas_xml is not None:
      top_area = areas_xml.find('Area')
      if top_area is not None:
        self.project_name = top_area.get('Name')
        areas = top_area.find('Areas')
        if areas is not None:
          for area_xml in areas.iter('Area'):
            area = self._parse_area(area_xml)
            self.areas.append(area)

    # HVAC controllers are in their own parent node so we need to parse these in their own loop
    # in this version we only get the core values and ignore any schedules.
    # schedules could be added in a later version
    hvac_area = root.find('HVACs')
    if hvac_area is not None:
      for hvac_xml in hvac_area.iter('HVAC'):
        hvac = self._parse_hvac(hvac_xml)
        _LOGGER.debug('HVAC Values: %s', vars(hvac))
        self.hvacs.append(hvac)

    return True

  def _parse_hvac(self, hvac_xml: ET.Element) -> HVAC:
    """Parses an HVAC, which is generally a thermostat controlling a heating ventilation and cooling unit"""
    return HVAC(self._lutron,
                name=hvac_xml.get('Name') or "Unknown HVAC",
                integration_id=int(hvac_xml.get('IntegrationID') or 0),
                uuid=hvac_xml.get('UUID') or "",
                temp_units=int(hvac_xml.get('TemperatureUnits') or 0),
                avail_op_modes=hvac_xml.get('AvailableOperatingModes') or "",
                avail_fan_modes=hvac_xml.get('AvailableFanModes') or "",
                avail_misc_features=hvac_xml.get('AvailableMiscFeatures') or "",
                min_temp_cool=hvac_xml.get('MinCoolSet') or "",
                max_temp_cool=hvac_xml.get('MaxCoolSet') or "",
                min_temp_heat=hvac_xml.get('MinHeatSet') or "",
                max_temp_heat=hvac_xml.get('MaxHeatSet') or "",
                heat_cool_delta=hvac_xml.get('HeatCoolDelta') or "")

  def _parse_area(self, area_xml: ET.Element) -> Area:
    """Parses an Area tag, which is effectively a room, depending on how the
    Lutron controller programming was done."""
    occupancy_group_id = area_xml.get('OccupancyGroupAssignedToID')
    occupancy_group = self._occupancy_groups.get(occupancy_group_id) if occupancy_group_id else None
    area_name = area_xml.get('Name') or "Unknown Area"
    if not occupancy_group and occupancy_group_id:
      _LOGGER.warning("Occupancy Group not found for Area: %s; ID: %s", area_name, occupancy_group_id)
    area = Area(self._lutron,
                name=area_name,
                integration_id=int(area_xml.get('IntegrationID') or 0),
                occupancy_group=occupancy_group)
    outputs = area_xml.find('Outputs')
    if outputs is not None:
      for output_xml in outputs:
        output = self._parse_output(output_xml)
        area.add_output(output)
    # device group in our case means keypad
    # device_group.get('Name') is the location of the keypad
    device_groups = area_xml.find('DeviceGroups')
    if device_groups is not None:
      for device_group in device_groups:
        devs: List[ET.Element] = []
        if device_group.tag == 'DeviceGroup':
          devices_xml = device_group.find('Devices')
          if devices_xml is not None:
            devs = list(devices_xml)
        elif device_group.tag == 'Device':
          devs = [device_group]
        else:
          _LOGGER.info("Unknown tag in DeviceGroups child %s" % device_group.tag)

        for device_xml in devs:
          if device_xml.tag != 'Device':
            continue
          device_type = device_xml.get('DeviceType')
          if device_type in (
              'HWI_SEETOUCH_KEYPAD',
              'SEETOUCH_KEYPAD',
              'INTERNATIONAL_SEETOUCH_KEYPAD',
              'SEETOUCH_TABLETOP_KEYPAD',
              'PICO_KEYPAD',
              'HYBRID_SEETOUCH_KEYPAD',
              'MAIN_REPEATER',
              'HOMEOWNER_KEYPAD',
              'PALLADIOM_KEYPAD',
              'HWI_SLIM',
              'GRAFIK_T_HYBRID_KEYPAD'):
            keypad = self._parse_keypad(device_xml, device_group)
            area.add_keypad(keypad)
          elif device_type == 'MOTION_SENSOR':
            motion_sensor = self._parse_motion_sensor(device_xml)
            area.add_sensor(motion_sensor)
    return area

  def _parse_output(self, output_xml: ET.Element) -> Output:
    """Parses an output, which is generally a switch controlling a set of
    lights/outlets, etc."""
    output_type = output_xml.get('OutputType') or "Unknown"
    name = output_xml.get('Name') or "Unknown Output"
    watts = int(output_xml.get('Wattage') or 0)
    integration_id = int(output_xml.get('IntegrationID') or 0)
    uuid = output_xml.get('UUID') or ""

    if output_type in ('SYSTEM_SHADE', 'SIVOIA_QED'):
      # Sivoia QS shades and the earlier Sivoia QED shade interfaces speak the
      # same OUTPUT commands (set level, raise, lower, stop).
      return Shade(self._lutron, name, watts, output_type, integration_id, uuid)
    if output_type == 'MOTOR':
      return Motor(self._lutron, name, watts, output_type, integration_id, uuid)
    if output_type == 'VENETIAN_BLIND':
      return Blind(self._lutron, name, watts, output_type, integration_id, uuid)
    return Output(self._lutron, name, watts, output_type, integration_id, uuid)

  def _parse_keypad(self, keypad_xml: ET.Element, device_group: ET.Element) -> Keypad:
    """Parses a keypad device (the Visor receiver is technically a keypad too)."""
    keypad = Keypad(self._lutron,
                    name=keypad_xml.get('Name') or "Unknown Keypad",
                    keypad_type=keypad_xml.get('DeviceType') or "Unknown Type",
                    location=device_group.get('Name') or "Unknown Location",
                    integration_id=int(keypad_xml.get('IntegrationID') or 0),
                    uuid=keypad_xml.get('UUID') or "")
    components = keypad_xml.find('Components')
    if components is None:
      return keypad
    for comp in components:
      if comp.tag != 'Component':
        continue
      comp_type = comp.get('ComponentType')
      if comp_type == 'BUTTON':
        button = self._parse_button(keypad, comp)
        keypad.add_button(button)
      elif comp_type == 'LED':
        led = self._parse_led(keypad, comp)
        keypad.add_led(led)
    return keypad

  def _parse_button(self, keypad: Keypad, component_xml: ET.Element) -> Button:
    """Parses a button device that part of a keypad."""
    button_xml = component_xml.find('Button')
    assert button_xml is not None
    name = button_xml.get('Engraving')
    button_type = button_xml.get('ButtonType') or "Unknown"
    direction = button_xml.get('Direction')
    # Hybrid keypads have dimmer buttons which have no engravings.
    if button_type == 'SingleSceneRaiseLower' or button_type == 'MasterRaiseLower':
      name = 'Dimmer ' + (direction or "")
    if not name:
      name = "Unknown Button"
    button = Button(self._lutron, keypad,
                    name=name,
                    num=int(component_xml.get('ComponentNumber') or 0),
                    button_type=button_type,
                    direction=direction,
                    uuid=button_xml.get('UUID') or "")
    return button

  def _parse_led(self, keypad: Keypad, component_xml: ET.Element) -> Led:
    """Parses an LED device that part of a keypad."""
    component_num = int(component_xml.get('ComponentNumber') or 0)
    led_base = 80
    if keypad.type == 'MAIN_REPEATER':
      led_base = 100
    led_num = component_num - led_base
    led_xml = component_xml.find('LED')
    assert led_xml is not None
    led = Led(self._lutron, keypad,
              name=('LED %d' % led_num),
              led_num=led_num,
              component_num=component_num,
              uuid=led_xml.get('UUID') or "")
    return led

  def _parse_motion_sensor(self, sensor_xml: ET.Element) -> MotionSensor:
    """Parses a motion sensor object.

    TODO: We don't actually do anything with these yet. There's a lot of info
    that needs to be managed to do this right. We'd have to manage the occupancy
    groups, what's assigned to them, and when they go (un)occupied. We'll handle
    this later.
    """
    return MotionSensor(self._lutron,
                        name=sensor_xml.get('Name') or "Unknown Sensor",
                        integration_id=int(sensor_xml.get('IntegrationID') or 0),
                        uuid=sensor_xml.get('UUID') or "")

  def _parse_occupancy_group(self, group_xml: ET.Element) -> OccupancyGroup:
    """Parses an Occupancy Group object.

    These are defined outside of the areas in the XML.  Areas refer to these
    objects by ID.
    """
    return OccupancyGroup(self._lutron,
                          group_number=group_xml.get('OccupancyGroupNumber') or "",
                          uuid=group_xml.get('UUID') or "")

  def _parse_timeclock(self, timeclock_xml: ET.Element) -> Timeclock:
    """Parses a Timeclock object, which holds the repeater's internal
    schedule (named events that drive outputs and occupancy sensors)."""
    timeclock = Timeclock(self._lutron,
                          name=timeclock_xml.get('Name') or "Unknown Timeclock",
                          integration_id=int(timeclock_xml.get('IntegrationID') or 0),
                          uuid=timeclock_xml.get('UUID') or "")
    modes_xml = timeclock_xml.find('TimeclockModes')
    if modes_xml is not None:
      for mode_xml in modes_xml:
        if mode_xml.tag != 'TimeclockMode':
          continue
        timeclock.add_mode(mode_xml.get('Name') or "",
                           int(mode_xml.get('Index') or 0))
    events_xml = timeclock_xml.find('TimeClockEvents')
    if events_xml is not None:
      for event_xml in events_xml:
        if event_xml.tag != 'TimeClockEvent':
          continue
        timeclock.add_event(self._parse_timeclock_event(event_xml))
    return timeclock

  def _parse_timeclock_event(self, event_xml: ET.Element) -> Dict[str, Any]:
    """Parses a single event within a timeclock into a plain dict."""
    return {'name': event_xml.get('Name') or "Unknown Event",
            'event_number': int(event_xml.get('EventNumber') or 0),
            'type': event_xml.get('Type') or "",
            'time': event_xml.get('Time') or "",
            'variable_event': event_xml.get('VariableEvent') or "",
            'days': event_xml.get('Days') or "",
            'mode': event_xml.get('Mode') or "",
            'uuid': event_xml.get('UUID') or ""}

class Lutron(object):
  """Main Lutron Controller class.

  This object owns the connection to the controller, the rooms that exist in the
  network, handles dispatch of incoming status updates, etc.
  """

  # All Lutron commands start with one of these characters
  # See http://www.lutron.com/TechnicalDocumentLibrary/040249.pdf
  OP_EXECUTE = '#'
  OP_QUERY = '?'
  OP_RESPONSE = '~'

  def __init__(self, host: str, user: str, password: str) -> None:
    """Initializes the Lutron object. No connection is made to the remote
    device."""
    self._host = host
    self._user = user
    self._password = password
    self._name = ""
    self._conn = LutronConnection(host, user, password, self._recv)
    self._ids: Dict[str, Dict[int, LutronEntity]] = {}
    self._legacy_subscribers: Dict[LutronEntity, Callable[[LutronEntity], None]] = {}
    self._areas: List[Area] = []
    self._timeclocks: List[Timeclock] = []
    self._hvacs: List[HVAC] = []
    self._guid = ""

  @property
  def areas(self) -> List[Area]:
    """Return the areas that were discovered for this Lutron controller."""
    return self._areas
  
  @property
  def hvacs(self) -> List[HVAC]:
    """Return the hvacs that were discovered for this Lutron controller."""
    return self._hvacs

  @property
  def timeclocks(self) -> List[Timeclock]:
    """Return the timeclocks (internal repeater schedules) that were
    discovered for this Lutron controller."""
    return self._timeclocks

  def set_guid(self, guid: str) -> None:
    self._guid = guid

  @property
  def guid(self) -> str:
    return self._guid

  @property
  def name(self) -> str:
    return self._name

  def subscribe(self, obj: LutronEntity, handler: Callable[[LutronEntity], None]) -> None:
    """Subscribes to status updates of the requested object.

    DEPRECATED

    The handler will be invoked when the controller sends a notification
    regarding changed state. The user can then further query the object for the
    state itself."""
    if not isinstance(obj, LutronEntity):
      raise InvalidSubscription("Subscription target not a LutronEntity")
    _LOGGER.warning("DEPRECATED: Subscribing via Lutron.subscribe is obsolete. "
                    "Please use LutronEntity.subscribe")
    if obj not in self._legacy_subscribers:
      self._legacy_subscribers[obj] = handler
      obj.subscribe(self._dispatch_legacy_subscriber, None)

  def register_id(self, cmd_type: str, obj: LutronEntity) -> None:
    """Registers an object (through its integration id) to receive update
    notifications. This is the core mechanism how Output and Keypad objects get
    notified when the controller sends status updates."""
    ids = self._ids.setdefault(cmd_type, {})
    if obj.id in ids:
      raise IntegrationIdExistsError
    self._ids[cmd_type][obj.id] = obj

  def _dispatch_legacy_subscriber(self, obj: LutronEntity, *args: Any, **kwargs: Any) -> None:
    """This dispatches the registered callback for 'obj'. This is only used
    for legacy subscribers since new users should register with the target
    object directly."""
    if obj in self._legacy_subscribers:
      self._legacy_subscribers[obj](obj)

  def _recv(self, line: str) -> None:
    """Invoked by the connection manager to process incoming data."""
    if line == '':
      return
    # Only handle query response messages, which are also sent on remote status
    # updates (e.g. user manually pressed a keypad button)
    if line[0] != Lutron.OP_RESPONSE:
      _LOGGER.debug("ignoring %s" % line)
      return
    parts = line[1:].split(',')
    cmd_type = parts[0]
    integration_id = int(parts[1])
    args = parts[2:]
    if cmd_type not in self._ids:
      _LOGGER.info("Unknown cmd %s (%s)" % (cmd_type, line))
      return
    ids = self._ids[cmd_type]
    if integration_id not in ids:
      _LOGGER.warning("Unknown id %d (%s)" % (integration_id, line))
      return
    obj = ids[integration_id]
    obj.handle_update(args)

  def connect(self) -> None:
    """Connects to the Lutron controller to send and receive commands and status"""
    self._conn.connect()

  def disconnect(self, timeout: float = 5.0) -> None:
    """Closes the connection and stops the background reader thread.

    Idempotent. Blocks until the thread exits or timeout seconds elapse, except
    when called from the reader thread itself, where it returns immediately. A
    disconnected Lutron cannot be reconnected; construct a new one instead.
    """
    self._conn.disconnect(timeout)

  def send(self, op: str, cmd: str, integration_id: int, *args: Any) -> None:
    """Formats and sends the requested command to the Lutron controller."""
    out_cmd = ",".join(
        (cmd, str(integration_id)) + tuple((str(x) for x in args if x is not None)))
    self._conn.send(op + out_cmd)

  def timeclock_execute_event(self, timeclock_id: int, event_index: int) -> None:
    """Execute the indexed event of the given timeclock.

    Convenience wrapper around the raw TIMECLOCK protocol command (action 5)
    used by the Home Assistant service layer, which addresses events by
    numeric index (1-based, per the protocol).
    """
    self.send(Lutron.OP_EXECUTE, Timeclock._CMD_TYPE, timeclock_id,
              Timeclock._ACTION_EXECUTE_EVENT, event_index)

  def timeclock_set_event_enabled(self, timeclock_id: int, event_index: int,
                                   enabled: bool) -> None:
    """Enable or disable the indexed event of the given timeclock.

    Convenience wrapper around the raw TIMECLOCK protocol command (action 6,
    1 = enable, 2 = disable).
    """
    self.send(Lutron.OP_EXECUTE, Timeclock._CMD_TYPE, timeclock_id,
              Timeclock._ACTION_SET_EVENT_ENABLED, event_index,
              1 if enabled else 2)

  def load_xml_db(self, cache_path: Optional[str] = None) -> bool:
    """Load the Lutron database from the server.

    If a locally cached copy is available, use that instead.
    """

    xml_db: Optional[bytes] = None
    loaded_from: Optional[str] = None
    if cache_path:
      try:
        with open(cache_path, 'rb') as f:
          xml_db = f.read()
          loaded_from = 'cache'
      except Exception:
        pass
    if not loaded_from:
      import urllib.request
      url = 'http://' + self._host + '/DbXmlInfo.xml'
      # Some repeaters (e.g. HomeWorks QS) serve DbXmlInfo.xml over HTTP/1.1 with
      # no Content-Length and keep the connection open. With no length delimiter,
      # read() relies on the server closing the connection to signal end-of-body,
      # and under load a short read can return a truncated document that fails to
      # parse ("not well-formed (invalid token)"). Ask the server to close the
      # connection so the body is delimited by EOF, and set an explicit timeout.
      req = urllib.request.Request(url, headers={'Connection': 'close'})
      with urllib.request.urlopen(req, timeout=60) as xmlfile:
        xml_db = xmlfile.read()
        loaded_from = 'repeater'

    _LOGGER.info("Loaded xml db from %s" % loaded_from)

    assert xml_db is not None

    parser = LutronXmlDbParser(lutron=self, xml_db_str=xml_db)
    assert(parser.parse())     # throw our own exception
    self._areas = parser.areas
    self._timeclocks = parser.timeclocks
    self._hvacs = parser.hvacs
    self._name = parser.project_name or ""

    _LOGGER.info('Found Lutron project: %s, %d areas' % (
        self._name, len(self.areas)))
    _LOGGER.info('Found %d timeclocks' % len(self._timeclocks))

    if cache_path and loaded_from == 'repeater':
      with open(cache_path, 'wb') as f:
        f.write(xml_db)

    return True


class _TimeoutAwareEvent(object):
  """Wraps a threading.Event so that a waiter which times out deregisters
  itself from its _RequestHelper.

  Without this, an abandoned waiter would linger in the helper's pending list
  forever: _RequestHelper.request() only executes its action when the list is
  empty, so a single leaked event would permanently suppress all further
  queries for that device (every getter would silently time out and return
  stale defaults).
  """

  def __init__(self, helper: "_RequestHelper",
               event: threading.Event) -> None:
    self._helper = helper
    self._event = event

  def wait(self, timeout: Optional[float] = None) -> bool:
    """Waits for the event; on timeout, removes it from the helper."""
    if self._event.wait(timeout):
      return True
    self._helper.discard(self._event)
    return False

  def set(self) -> None:
    self._event.set()

  def is_set(self) -> bool:
    return self._event.is_set()


class _RequestHelper(object):
  """A class to help with sending queries to the controller and waiting for
  responses.

  It is a wrapper used to help with executing a user action
  and then waiting for an event when that action completes.

  The user calls request() and gets back an event on which they then wait.

  If multiple clients of a lutron object (say an Output) want to get a status
  update on the current brightness (output level), we don't want to spam the
  controller with (near)identical requests. So, if a request is pending, we
  just enqueue another waiter on the pending request and return a new event
  object. All waiters will be woken up when the reply is received and the
  wait list is cleared.

  NOTE: Only the first enqueued action is executed as the assumption is that the
  queries will be identical in nature.
  """

  def __init__(self) -> None:
    """Initialize the request helper class."""
    self.__lock = threading.Lock()
    self.__events: List[threading.Event] = []

  def request(self, action: Callable[[], Any]) -> _TimeoutAwareEvent:
    """Request an action to be performed, in case one."""
    ev = threading.Event()
    first = False
    with self.__lock:
      if len(self.__events) == 0:
        first = True
      self.__events.append(ev)
    if first:
      action()
    return _TimeoutAwareEvent(self, ev)

  def discard(self, event: threading.Event) -> None:
    """Removes an event from the pending list, e.g. when a waiter times out
    and gives up on its query. No-op if the event is not pending."""
    with self.__lock:
      try:
        self.__events.remove(event)
      except ValueError:
        pass

  def notify(self) -> None:
    with self.__lock:
      events = self.__events
      self.__events = []
    for ev in events:
      ev.set()

# This describes the type signature of the callback that LutronEntity
# subscribers must provide.
LutronEventHandler = Callable[['LutronEntity', Any, 'LutronEvent', Dict[str, Any]], None]


class LutronEvent(Enum):
  """Base class for the events LutronEntity-derived objects can produce."""
  pass


class LutronEntity(object):
  """Base class for all the Lutron objects we'd like to manage. Just holds basic
  common info we'd rather not manage repeatedly."""

  def __init__(self, lutron: Lutron, name: str, uuid: str) -> None:
    """Initializes the base class with common, basic data."""
    self._lutron = lutron
    self._name = name
    self._subscribers: List[Tuple[LutronEventHandler, Any]] = []
    self._uuid = uuid

  @property
  def name(self) -> str:
    """Returns the entity name (e.g. Pendant)."""
    return self._name

  @property
  def uuid(self) -> str:
    return self._uuid

  @property
  def legacy_uuid(self) -> Optional[str]:
    """Return a synthesized uuid."""
    return None

  @property
  def id(self) -> int:
    """The integration id"""
    raise NotImplementedError

  def _dispatch_event(self, event: LutronEvent, params: Dict[str, Any]) -> None:
    """Dispatches the specified event to all the subscribers.

    Iterates a snapshot: a handler may unsubscribe itself, and consumers may
    unsubscribe from another thread while the reader thread is dispatching.
    Mutating the list under a live iterator silently skips the element after
    the removed one, so some subscribers would miss the event entirely.
    """
    for handler, context in list(self._subscribers):
      handler(self, context, event, params)

  def subscribe(self, handler: LutronEventHandler, context: Any) -> Callable[[], None]:
    """Subscribes to events from this entity.

    handler: A callable object that takes the following arguments (in order)
             obj: the LutronEntity object that generated the event
             context: user-supplied (to subscribe()) context object
             event: the LutronEvent that was generated.
             params: a dict of event-specific parameters

    context: User-supplied, opaque object that will be passed to handler.
    Returns: A callable that can be used to unsubscribe from the event.
    """
    self._subscribers.append((handler, context))
    return lambda: self._subscribers.remove((handler, context))

  def handle_update(self, args: List[str]) -> bool:
    """The handle_update callback is invoked when an event is received
    for the this entity.

    Returns:
      True - If event was valid and was handled.
      False - otherwise.
    """
    return False

def _setpoint_param(value: float) -> str:
  """Format a setpoint for an HVAC command; 0 means unset, and the Lutron
  integration protocol requires 255 to leave a parameter unchanged."""
  return str(value) if value else "255"


class HVAC(LutronEntity):
    """This is the HVAC entity in Lutron universe. This generally refers to a
  thermostat"""
    _CMD_TYPE = "HVAC"

    class FanModes(Enum):
        """Possible fan modes"""
        AUTO = 1
        ON = 2
        CYCLER = 3
        NO_FAN = 4
        HIGH = 5
        MEDIUM = 6
        LOW = 7
        TOP = 8

    class OperatingModes(Enum):
        """Possible operating modes"""
        OFF = 1
        HEAT = 2
        COOL = 3
        AUTO = 4
        EMERGENCY_HEAT = 5
        LOCKED = 6
        FAN = 7
        DRY = 8

    class CallStatus(Enum):
        """Possible status"""
        OFFLASTHEAT = 0
        HEATS1 = 1
        HEATS1S2 = 2
        HEATS1S2S3 = 3
        HEATS3 = 4
        OFFLASTCOOL = 5
        COOLS1 = 6
        COOLS1S2 = 7
        OFF = 8
        EMGHEAT = 9
        DRY = 10

    class ScheduleStatus(Enum):
        """Possible status"""
        SCHEDULE_UNAVAILABLE = 0
        FOLLOWING_SCHEDULE = 1
        PERMANENT_HOLD = 2
        TEMPORARY_HOLD = 3

    class SensorStatus(Enum):
        """Possible temperature sensor connection statuses"""
        ALL_SENSORS_ACTIVE = 1
        MISSING_SENSOR = 2
        WIRED_SENSOR_ONLY = 3
        NO_SENSOR = 4

    class SystemMode(Enum):
        """Possible system modes"""
        NORMAL = 1
        AWAY = 2
        GREEN = 3

    class Event(LutronEvent):
        """Output events that can be generated."""
        TEMP_CURRENT_F = 1
        TEMP_SETPOINTS_F = 2
        OPERATING_MODE = 3
        FAN_MODE = 4
        ECO_MODE = 5
        ECO_OFFSET = 6
        SCHEDULE_STATUS = 7
        SENSOR_STATUS = 8
        SCHEDULE_EVENT = 9
        SCHEDULE_DAY_ASSIGNMENT = 10
        SYSTEM_MODE = 11
        TEMP_SETPOINTS_F_NO_ECO = 12
        EMERGENCY_HEAT_AVAILABLE = 13
        CALL_STATUS = 14
        TEMP_CURRENT_C = 15
        TEMP_SETPOINTS_C = 16
        TEMP_SETPOINTS_C_NO_ECO = 17
        SINGLE_SETPOINT_F = 18
        SINGLE_SETPOINT_C = 19
        FAN_STATUS = 20

    def __init__(
        self,
        lutron: Lutron,
        name: str,
        integration_id: int,
        uuid: str,
        temp_units: int,
        avail_op_modes: str,
        avail_fan_modes: str,
        avail_misc_features: str,
        min_temp_cool: str,
        max_temp_cool: str,
        min_temp_heat: str,
        max_temp_heat: str,
        heat_cool_delta: str,
    ) -> None:
        """Initializes the HVAC controller."""
        super(HVAC, self).__init__(lutron, name, uuid)
        self._query_waiters = _RequestHelper()
        self._integration_id = integration_id
        self._lutron.register_id(HVAC._CMD_TYPE, self)
        self._temp_units = "F" if temp_units == 1 else "C"
        self._heat_cool_delta = heat_cool_delta if heat_cool_delta else 3
        self._operating_modes = [
          '_'.join(item.strip().split()).upper()
          for item in avail_op_modes.split(',')
          if item.strip()
        ]
        self._fan_modes = [
          '_'.join(item.strip().split()).upper()
          for item in avail_fan_modes.split(',')
          if item.strip()
        ]
        self._avail_misc_features = [
          '_'.join(item.strip().split()).upper()
          for item in avail_misc_features.split(',')
          if item.strip()
        ]
        self._eco_mode = False
        self._eco_offset: float = 0.0
        self._min_temp_cool = min_temp_cool
        self._max_temp_cool = max_temp_cool
        self._min_temp_heat = min_temp_heat
        self._max_temp_heat = max_temp_heat
        self._call_status = HVAC.CallStatus.OFF.name
        self._schedule_status = HVAC.ScheduleStatus.SCHEDULE_UNAVAILABLE.name
        self._current_fan = HVAC.FanModes.NO_FAN.name
        self._current_mode = HVAC.OperatingModes.OFF.name
        self._sensor_status = ''
        self._system_mode = ''
        self._emergency_heat_available = False
        self._schedule_events: Dict[Tuple[int, int], Dict[str, Any]] = {}
        self._schedule_day_assignments: Dict[int, int] = {}
        self._current_temp_c = 0.0
        self._current_temp_f: float = 0
        self._setpoint_cool_c = 0.0
        self._setpoint_heat_c = 0.0
        self._setpoint_cool_f: float = 0
        self._setpoint_heat_f: float = 0
        self._setpoint_cool_f_no_eco: float = 0.0
        self._setpoint_heat_f_no_eco: float = 0.0
        self._setpoint_cool_c_no_eco: float = 0.0
        self._setpoint_heat_c_no_eco: float = 0.0
        self._single_setpoint_f: float = 0.0
        self._negative_drift_f: float = 0.0
        self._positive_drift_f: float = 0.0
        self._single_setpoint_c: float = 0.0
        self._negative_drift_c: float = 0.0
        self._positive_drift_c: float = 0.0
        self._fan_status: int = 0

    def __str__(self) -> str:
        """Returns a pretty-printed string for this object."""
        return 'HVAC name: "%s" id: %d' % (self._name, self._integration_id)

    def __repr__(self) -> str:
        """Returns a stringified representation of this object."""
        return str({'name': self._name, 'id': self._integration_id})

    @property
    def id(self) -> int:
        """The integration id"""
        return self._integration_id

    @property
    def avail_misc_features(self) -> List[str]:
        """The available miscellaneous features"""
        return self._avail_misc_features

    @property
    def avail_operating_modes(self) -> List[str]:
        """The operating modes available on this device"""
        return self._operating_modes

    @property
    def avail_fan_modes(self) -> List[str]:
        """The fan modes available on this device"""
        return self._fan_modes

    @property
    def temp_units(self) -> str:
        """The temperature units used by this device, 'F' or 'C'"""
        return self._temp_units

    @property
    def min_temp_cool(self) -> str:
        """The minimum cool setpoint, as reported by the device"""
        return self._min_temp_cool

    @property
    def max_temp_cool(self) -> str:
        """The maximum cool setpoint, as reported by the device"""
        return self._max_temp_cool

    @property
    def min_temp_heat(self) -> str:
        """The minimum heat setpoint, as reported by the device"""
        return self._min_temp_heat

    @property
    def max_temp_heat(self) -> str:
        """The maximum heat setpoint, as reported by the device"""
        return self._max_temp_heat
    
    @property
    def heat_cool_delta(self) -> Union[str, int]:
        """The required delta between heat and cool setpoints"""
        return self._heat_cool_delta

    def handle_update(self, args: List[str]) -> bool:
        """Handles an event update for this object, e.g. temp level change."""
        _LOGGER.debug("HVAC handle_update %d -- "
          "%s" % (self._integration_id, args))

        def _u_current_temp_f(temp: str) -> bool:
            """Handles current temp interaction"""
            if self._current_temp_f != float(temp):
              self._current_temp_f = float(temp)
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.TEMP_CURRENT_F, 
                {'current_temp_f': self._current_temp_f}
              )
              return True
            return False
        
        def _u_current_temp_c(temp: str) -> bool:
            """Handles current temp interaction"""
            if self._current_temp_c != float(temp):
              self._current_temp_c = float(temp)
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.TEMP_CURRENT_C, 
                {'current_temp_c': self._current_temp_c}
              )
              return True
            return False

        def _u_setpoints_f(heat: str, cool: str) -> bool:
            """Handles setpoint interaction"""
            notify = False
            if self._setpoint_cool_f != float(cool):
              self._setpoint_cool_f = float(cool)
              notify = True
            if self._setpoint_heat_f != float(heat):
              self._setpoint_heat_f = float(heat)
              notify = True
            if notify:
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.TEMP_SETPOINTS_F, 
                {'setpoint_heat_f': self._setpoint_heat_f,
                 'setpoint_cool_f': self._setpoint_cool_f}
              )
              return True
            return False
        
        def _u_setpoints_c(heat: str, cool: str) -> bool:
            """Handles setpoint interaction"""
            notify = False
            if self._setpoint_cool_c != float(cool):
              self._setpoint_cool_c = float(cool)
              notify = True
            if self._setpoint_heat_c != float(heat):
              self._setpoint_heat_c = float(heat)
              notify = True
            if notify:
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.TEMP_SETPOINTS_C, 
                {'setpoint_heat_c': self._setpoint_heat_c,
                 'setpoint_cool_c': self._setpoint_cool_c}
              )
              return True
            return False

        def _u_operating_mode(mode: str) -> bool:
            """Handles operating mode interaction"""
            if self._current_mode != HVAC.OperatingModes(int(mode)).name:
              self._current_mode = HVAC.OperatingModes(int(mode)).name
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.OPERATING_MODE, 
                {'current_mode': self._current_mode}
              )
              return True
            return False

        def _u_fan_mode(mode: str) -> bool:
            """Handles fan mode interaction"""
            if self._current_fan != HVAC.FanModes(int(mode)).name:
              self._current_fan = HVAC.FanModes(int(mode)).name
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.FAN_MODE, 
                {'current_fan': self._current_fan}
              )
              return True
            return False

        def _u_call_status(mode: str) -> bool:
            """Handles call status"""
            if self._call_status != HVAC.CallStatus(int(mode)).name:
              self._call_status = HVAC.CallStatus(int(mode)).name
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.CALL_STATUS, 
                {'call_status': self._call_status}
              )
              return True
            return False
        
        def _u_schedule_status(mode: str) -> bool:
            """Handles schedule status"""
            if self._schedule_status != HVAC.ScheduleStatus(int(mode)).name:
              self._schedule_status = HVAC.ScheduleStatus(int(mode)).name
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.SCHEDULE_STATUS, 
                {'schedule_status': self._schedule_status}
              )
              return True
            return False

        def _u_eco_mode(mode: str) -> bool:
            """Handles eco mode status"""
            mode_num = int(mode)-1
            if self._eco_mode != bool(mode_num):
              self._eco_mode = bool(mode_num)
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.ECO_MODE, 
                {'eco_mode': self._eco_mode}
              )
              return True
            return False

        def _u_eco_offset(offset: str) -> bool:
            """Handles eco offset"""
            if self._eco_offset != float(offset):
              self._eco_offset = float(offset)
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.ECO_OFFSET,
                {'eco_offset': self._eco_offset}
              )
              return True
            return False

        def _u_sensor_status(status: str) -> bool:
            """Handles temperature sensor connection status"""
            if self._sensor_status != HVAC.SensorStatus(int(status)).name:
              self._sensor_status = HVAC.SensorStatus(int(status)).name
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.SENSOR_STATUS,
                {'sensor_status': self._sensor_status}
              )
              return True
            return False

        def _u_system_mode(mode: str) -> bool:
            """Handles system mode"""
            if self._system_mode != HVAC.SystemMode(int(mode)).name:
              self._system_mode = HVAC.SystemMode(int(mode)).name
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.SYSTEM_MODE,
                {'system_mode': self._system_mode}
              )
              return True
            return False

        def _u_emergency_heat(available: str) -> bool:
            """Handles emergency heat availability"""
            available_bool = bool(int(available) - 1)
            if self._emergency_heat_available != available_bool:
              self._emergency_heat_available = available_bool
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.EMERGENCY_HEAT_AVAILABLE,
                {'emergency_heat_available': self._emergency_heat_available}
              )
              return True
            return False

        def _u_setpoints_f_no_eco(heat: str, cool: str) -> bool:
            """Handles setpoint interaction, no eco offset applied"""
            notify = False
            if self._setpoint_cool_f_no_eco != float(cool):
              self._setpoint_cool_f_no_eco = float(cool)
              notify = True
            if self._setpoint_heat_f_no_eco != float(heat):
              self._setpoint_heat_f_no_eco = float(heat)
              notify = True
            if notify:
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.TEMP_SETPOINTS_F_NO_ECO,
                {'setpoint_heat_f_no_eco': self._setpoint_heat_f_no_eco,
                 'setpoint_cool_f_no_eco': self._setpoint_cool_f_no_eco}
              )
              return True
            return False

        def _u_setpoints_c_no_eco(heat: str, cool: str) -> bool:
            """Handles setpoint interaction, no eco offset applied"""
            notify = False
            if self._setpoint_cool_c_no_eco != float(cool):
              self._setpoint_cool_c_no_eco = float(cool)
              notify = True
            if self._setpoint_heat_c_no_eco != float(heat):
              self._setpoint_heat_c_no_eco = float(heat)
              notify = True
            if notify:
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.TEMP_SETPOINTS_C_NO_ECO,
                {'setpoint_heat_c_no_eco': self._setpoint_heat_c_no_eco,
                 'setpoint_cool_c_no_eco': self._setpoint_cool_c_no_eco}
              )
              return True
            return False

        def _u_single_setpoint_f(setpoint: str, neg_drift: str,
                                  pos_drift: str) -> bool:
            """Handles single setpoint and drifts, Fahrenheit"""
            if (self._single_setpoint_f != float(setpoint)
                    or self._negative_drift_f != float(neg_drift)
                    or self._positive_drift_f != float(pos_drift)):
              self._single_setpoint_f = float(setpoint)
              self._negative_drift_f = float(neg_drift)
              self._positive_drift_f = float(pos_drift)
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.SINGLE_SETPOINT_F,
                {'single_setpoint_f': self._single_setpoint_f,
                 'negative_drift_f': self._negative_drift_f,
                 'positive_drift_f': self._positive_drift_f}
              )
              return True
            return False

        def _u_single_setpoint_c(setpoint: str, neg_drift: str,
                                  pos_drift: str) -> bool:
            """Handles single setpoint and drifts, Celsius"""
            if (self._single_setpoint_c != float(setpoint)
                    or self._negative_drift_c != float(neg_drift)
                    or self._positive_drift_c != float(pos_drift)):
              self._single_setpoint_c = float(setpoint)
              self._negative_drift_c = float(neg_drift)
              self._positive_drift_c = float(pos_drift)
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.SINGLE_SETPOINT_C,
                {'single_setpoint_c': self._single_setpoint_c,
                 'negative_drift_c': self._negative_drift_c,
                 'positive_drift_c': self._positive_drift_c}
              )
              return True
            return False

        def _u_schedule_event(schedule: str, event: str, hh: str, mm: str,
                               spc: str, sph: str) -> bool:
            """Handles schedule event details: start time and setpoints.

            Parameter order per the repeater: (Schedule#, Event#, HH, MM, SPC,
            SPH) -- cool setpoint precedes heat setpoint.
            """
            key = (int(schedule), int(event))
            entry = {'hour': int(hh), 'minute': int(mm),
                     'setpoint_cool': float(spc), 'setpoint_heat': float(sph)}
            if self._schedule_events.get(key) != entry:
              self._schedule_events[key] = entry
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.SCHEDULE_EVENT,
                {'schedule': key[0], 'event': key[1], **entry}
              )
              return True
            return False

        def _u_schedule_day_assignment(schedule: str, bitmap: str) -> bool:
            """Handles schedule day assignment bitmap (Sunday=bit0..Saturday=bit6)"""
            sched = int(schedule)
            days = int(bitmap)
            if self._schedule_day_assignments.get(sched) != days:
              self._schedule_day_assignments[sched] = days
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.SCHEDULE_DAY_ASSIGNMENT,
                {'schedule': sched, 'bitmap': days}
              )
              return True
            return False

        def _u_fan_status(status: str) -> bool:
            """Handles the raw fan status (action 20). Its value semantics are
            undocumented (hardware observed reporting 0), so the raw number is
            cached and dispatched as-is."""
            value = int(status)
            if self._fan_status != value:
              self._fan_status = value
              self._query_waiters.notify()
              self._dispatch_event(
                HVAC.Event.FAN_STATUS,
                {'fan_status': self._fan_status}
              )
              return True
            return False

        try:
          event = HVAC.Event(int(args[0]))
        except ValueError:
          _LOGGER.warning(
            'Lutron HVAC Action Number %s is not implemented',
            args[0]
          )
          return False  

        handler_functions: Dict[HVAC.Event, Callable[..., bool]] = {
          HVAC.Event.TEMP_CURRENT_F: _u_current_temp_f,
          HVAC.Event.TEMP_SETPOINTS_F: _u_setpoints_f,
          HVAC.Event.OPERATING_MODE: _u_operating_mode,
          HVAC.Event.FAN_MODE: _u_fan_mode,
          HVAC.Event.CALL_STATUS: _u_call_status,
          HVAC.Event.TEMP_CURRENT_C: _u_current_temp_c,
          HVAC.Event.TEMP_SETPOINTS_C: _u_setpoints_c,
          HVAC.Event.SCHEDULE_STATUS: _u_schedule_status,
          HVAC.Event.ECO_MODE: _u_eco_mode,
          HVAC.Event.ECO_OFFSET: _u_eco_offset,
          HVAC.Event.SENSOR_STATUS: _u_sensor_status,
          HVAC.Event.SYSTEM_MODE: _u_system_mode,
          HVAC.Event.EMERGENCY_HEAT_AVAILABLE: _u_emergency_heat,
          HVAC.Event.TEMP_SETPOINTS_F_NO_ECO: _u_setpoints_f_no_eco,
          HVAC.Event.TEMP_SETPOINTS_C_NO_ECO: _u_setpoints_c_no_eco,
          HVAC.Event.SINGLE_SETPOINT_F: _u_single_setpoint_f,
          HVAC.Event.SINGLE_SETPOINT_C: _u_single_setpoint_c,
          HVAC.Event.SCHEDULE_EVENT: _u_schedule_event,
          HVAC.Event.SCHEDULE_DAY_ASSIGNMENT: _u_schedule_day_assignment,
          HVAC.Event.FAN_STATUS: _u_fan_status,
        }
        if event in handler_functions:
            handler = handler_functions[event]
            try:
              handler(*args[1:])
            except Exception:
              # An unexpected parameter format or undocumented enum value from
              # the controller must not tear down the reader thread.
              _LOGGER.exception(
                "Error handling HVAC action %s for integration %d",
                args[0], self._integration_id)
              return False
            # Wake any waiter regardless of whether the handler considered the
            # value changed: the handlers only notify on change, but a query
            # waiter must be released by every response so the caller's
            # blocking getter can proceed (and, if the value is unchanged,
            # time out and re-arm future queries).
            self._query_waiters.notify()

        return True

    def last_setpoint_cool_f(self) -> float:
      """Returns last cached value of the temp level, no query performed."""
      return self._setpoint_cool_f

    def last_setpoint_heat_f(self) -> float:
      """Returns last cached value of the temp level, no query performed."""
      return self._setpoint_heat_f
    
    def __do_query_setpoint_f(self) -> None:
      """Helper to perform the actual query the current temp level of the
      thermostat."""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, self._integration_id,
              str(HVAC.Event.TEMP_SETPOINTS_F.value))

    @property
    def setpoint_cool_f(self) -> float:
      """Returns the current temp level by querying the remote controller."""
      ev = self._query_waiters.request(self.__do_query_setpoint_f)
      ev.wait(1.0)
      return self._setpoint_cool_f
    
    @setpoint_cool_f.setter
    def setpoint_cool_f(self, new_setpoint: float) -> None:
      """Sets the new temp level."""
      if self._setpoint_cool_f == new_setpoint:
        return
      self._lutron.send(Lutron.OP_EXECUTE, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.TEMP_SETPOINTS_F.value), 
        _setpoint_param(self._setpoint_heat_f), str(new_setpoint))
      self._setpoint_cool_f = new_setpoint

    @property
    def setpoint_heat_f(self) -> float:
      """Returns the current temp level by querying the remote controller."""
      ev = self._query_waiters.request(self.__do_query_setpoint_f)
      ev.wait(1.0)
      return self._setpoint_heat_f
  
    @setpoint_heat_f.setter
    def setpoint_heat_f(self, new_setpoint: float) -> None:
      """Sets the new temp level."""
      if self._setpoint_heat_f == new_setpoint:
        return
      self._lutron.send(Lutron.OP_EXECUTE, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.TEMP_SETPOINTS_F.value), 
        str(new_setpoint), _setpoint_param(self._setpoint_cool_f))
      self._setpoint_heat_f = new_setpoint

    def last_setpoint_cool_c(self) -> float:
      """Returns last cached value of the temp level, no query performed."""
      return self._setpoint_cool_c
    
    def last_setpoint_heat_c(self) -> float:
      """Returns last cached value of the temp level, no query performed."""
      return self._setpoint_heat_c
    
    def __do_query_setpoint_c(self) -> None:
      """Helper to perform the actual query the current temp level of the
      thermostat. For pure on/off loads the result is either 0.0 or 100.0."""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, self._integration_id,
              str(HVAC.Event.TEMP_SETPOINTS_C.value))

    @property
    def setpoint_cool_c(self) -> float:
      """Returns the current temp level by querying the remote controller."""
      ev = self._query_waiters.request(self.__do_query_setpoint_c)
      ev.wait(1.0)
      return self._setpoint_cool_c
    
    @setpoint_cool_c.setter
    def setpoint_cool_c(self, new_setpoint: float) -> None:
      """Sets the new temp level."""
      if self._setpoint_cool_c == new_setpoint:
        return
      self._lutron.send(Lutron.OP_EXECUTE, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.TEMP_SETPOINTS_C.value), 
        _setpoint_param(self._setpoint_heat_c), str(new_setpoint))
      self._setpoint_cool_c = new_setpoint

    @property
    def setpoint_heat_c(self) -> float:
      """Returns the current temp level by querying the remote controller."""
      ev = self._query_waiters.request(self.__do_query_setpoint_c)
      ev.wait(1.0)
      return self._setpoint_heat_c
  
    @setpoint_heat_c.setter
    def setpoint_heat_c(self, new_setpoint: float) -> None:
      """Sets the new temp level."""
      if self._setpoint_heat_c == new_setpoint:
        return
      self._lutron.send(Lutron.OP_EXECUTE, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.TEMP_SETPOINTS_C.value), 
        str(new_setpoint), _setpoint_param(self._setpoint_cool_c))
      self._setpoint_heat_c = new_setpoint

    def __do_query_current_temp(self) -> None:
        """Helper to perform the actual query the current temp level."""
        self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
          self._integration_id, HVAC.Event.TEMP_CURRENT_F.value)
        self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
          self._integration_id, HVAC.Event.TEMP_CURRENT_C.value)

    def last_temp_f(self) -> float:
        """Returns last cached value of the temp level, no query performed."""
        return self._current_temp_f
    
    def last_temp_c(self) -> float:
        """Returns last cached value of the temp level, no query performed."""
        return self._current_temp_c

    @property
    def current_temp_f(self) -> float:
        """Returns the current temp level by querying the repeater."""
        ev = self._query_waiters.request(self.__do_query_current_temp)
        ev.wait(1.0)
        return self._current_temp_f
    
    @property
    def current_temp_c(self) -> float:
        """Returns the current temp level by querying the repeater."""
        ev = self._query_waiters.request(self.__do_query_current_temp)
        ev.wait(1.0)
        return self._current_temp_c

    def __query_call_status(self) -> None:
        """Helper to perform actual query for call status of thermostat."""
        self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
          self._integration_id, HVAC.Event.CALL_STATUS.value)
    
    def last_status(self) -> str:
        """Returns last cached value of status, no query is performed."""
        return self._call_status

    @property
    def call_status(self) -> str:
        """Returns the current status by querying the remote controller."""
        ev = self._query_waiters.request(self.__query_call_status)
        ev.wait(1.0)
        return self._call_status

    def __do_query_current_mode(self) -> None:
        """Helper to perform the actual query of the current mode"""
        self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
          self._integration_id, HVAC.Event.OPERATING_MODE.value)

    def last_mode(self) -> str:
        """Returns last cached value of operating mode, no query performed."""
        return self._current_mode

    @property
    def current_mode(self) -> str:
        """Returns the operating mode by querying the remote controller."""
        ev = self._query_waiters.request(self.__do_query_current_mode)
        ev.wait(1.0)
        return self._current_mode

    @current_mode.setter
    def current_mode(self, new_mode: str) -> None:
        """Sets the new operating mode."""
        if self._current_mode == new_mode:
            return
        mode = HVAC.OperatingModes[new_mode].value
        self._lutron.send(Lutron.OP_EXECUTE, HVAC._CMD_TYPE, 
          self._integration_id, str(HVAC.Event.OPERATING_MODE.value), mode)
        self._current_mode = new_mode

    def __do_query_current_eco_mode(self) -> None:
        """Helper to perform the actual query of the current eco mode"""
        self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
          self._integration_id, HVAC.Event.ECO_MODE.value)

    def last_eco_mode(self) -> bool:
        """Returns last cached value of the eco mode, no query performed."""
        return self._eco_mode

    @property
    def eco_mode(self) -> bool:
        """Returns the eco mode by querying the remote controller."""
        ev = self._query_waiters.request(self.__do_query_current_eco_mode)
        ev.wait(1.0)
        return self._eco_mode

    @eco_mode.setter
    def eco_mode(self, new_mode: bool) -> None:
        """Sets the new eco mode."""
        if self._eco_mode == new_mode:
            return
        self._lutron.send(Lutron.OP_EXECUTE, HVAC._CMD_TYPE, 
          self._integration_id, str(HVAC.Event.ECO_MODE.value), 
          str(int(new_mode)+1))
        self._eco_mode = new_mode

    def __do_query_current_fan(self) -> None:
        """Helper to perform the actual query of the fan mode"""
        self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
          self._integration_id, HVAC.Event.FAN_MODE.value)

    def last_fan_mode(self) -> str:
        """Returns last cached fan mode, no query is performed."""
        return self._current_fan

    @property
    def current_fan(self) -> str:
        """Returns the current fan mode by querying the remote controller."""
        ev = self._query_waiters.request(self.__do_query_current_fan)
        ev.wait(1.0)
        return self._current_fan

    @current_fan.setter
    def current_fan(self, new_mode: str) -> None:
        """Sets the new fan mode."""
        if self._current_fan == new_mode:
            return
        mode = HVAC.FanModes[new_mode].value
        self._lutron.send(Lutron.OP_EXECUTE, HVAC._CMD_TYPE, 
          self._integration_id, str(HVAC.Event.FAN_MODE.value), mode)
        self._current_fan = new_mode

    def last_sch_stat(self) -> str:
      """Returns last cached value of the schedule, no query performed."""
      return self._schedule_status
  
    def __do_query_sch_stat(self) -> None:
      """Helper to perform the actual query of the schedule"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
        self._integration_id, HVAC.Event.SCHEDULE_STATUS.value)
      
    @property
    def schedule_status(self) -> str:
      """Returns current schedule status by querying the remote controller."""
      ev = self._query_waiters.request(self.__do_query_sch_stat)
      ev.wait(1.0)
      return self._schedule_status
    
    @schedule_status.setter
    def schedule_status(self, new_mode: str) -> None:
      """Set the schedule status"""
      if self._schedule_status == new_mode:
        return
      mode = HVAC.ScheduleStatus[new_mode].value
      self._lutron.send(Lutron.OP_EXECUTE, HVAC._CMD_TYPE, 
        self._integration_id, HVAC.Event.SCHEDULE_STATUS.value, mode)
      self._schedule_status = new_mode

    def last_eco_offset(self) -> float:
      """Returns last cached value of the eco offset, no query performed."""
      return self._eco_offset

    def __do_query_eco_offset(self) -> None:
      """Helper to perform the actual query of the eco offset"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.ECO_OFFSET.value))

    @property
    def eco_offset(self) -> float:
      """Returns the eco offset by querying the remote controller."""
      ev = self._query_waiters.request(self.__do_query_eco_offset)
      ev.wait(1.0)
      return self._eco_offset

    def last_sensor_status(self) -> str:
      """Returns last cached value of the temperature sensor connection
      status, no query performed."""
      return self._sensor_status

    def __do_query_sensor_status(self) -> None:
      """Helper to perform the actual query of the sensor connection status"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.SENSOR_STATUS.value))

    @property
    def sensor_status(self) -> str:
      """Returns the temperature sensor connection status by querying the
      remote controller."""
      ev = self._query_waiters.request(self.__do_query_sensor_status)
      ev.wait(1.0)
      return self._sensor_status

    def last_system_mode(self) -> str:
      """Returns last cached value of the system mode, no query performed."""
      return self._system_mode

    def __do_query_system_mode(self) -> None:
      """Helper to perform the actual query of the system mode"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.SYSTEM_MODE.value))

    @property
    def system_mode(self) -> str:
      """Returns the system mode by querying the remote controller."""
      ev = self._query_waiters.request(self.__do_query_system_mode)
      ev.wait(1.0)
      return self._system_mode

    def last_emergency_heat_available(self) -> bool:
      """Returns last cached value of the emergency heat availability, no
      query performed."""
      return self._emergency_heat_available

    def __do_query_emergency_heat(self) -> None:
      """Helper to perform the actual query of the emergency heat availability"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.EMERGENCY_HEAT_AVAILABLE.value))

    @property
    def emergency_heat_available(self) -> bool:
      """Returns the emergency heat availability by querying the remote
      controller."""
      ev = self._query_waiters.request(self.__do_query_emergency_heat)
      ev.wait(1.0)
      return self._emergency_heat_available

    def last_setpoint_heat_f_no_eco(self) -> float:
      """Returns last cached value of the heat setpoint without eco offset,
      no query performed."""
      return self._setpoint_heat_f_no_eco

    def last_setpoint_cool_f_no_eco(self) -> float:
      """Returns last cached value of the cool setpoint without eco offset,
      no query performed."""
      return self._setpoint_cool_f_no_eco

    def __do_query_setpoints_f_no_eco(self) -> None:
      """Helper to perform the actual query of the heat/cool setpoints in
      Fahrenheit, without eco offset applied"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.TEMP_SETPOINTS_F_NO_ECO.value))

    @property
    def setpoint_heat_f_no_eco(self) -> float:
      """Returns the heat setpoint (without eco offset) by querying the
      remote controller."""
      ev = self._query_waiters.request(self.__do_query_setpoints_f_no_eco)
      ev.wait(1.0)
      return self._setpoint_heat_f_no_eco

    @property
    def setpoint_cool_f_no_eco(self) -> float:
      """Returns the cool setpoint (without eco offset) by querying the
      remote controller."""
      ev = self._query_waiters.request(self.__do_query_setpoints_f_no_eco)
      ev.wait(1.0)
      return self._setpoint_cool_f_no_eco

    def last_setpoint_heat_c_no_eco(self) -> float:
      """Returns last cached value of the heat setpoint without eco offset,
      no query performed."""
      return self._setpoint_heat_c_no_eco

    def last_setpoint_cool_c_no_eco(self) -> float:
      """Returns last cached value of the cool setpoint without eco offset,
      no query performed."""
      return self._setpoint_cool_c_no_eco

    def __do_query_setpoints_c_no_eco(self) -> None:
      """Helper to perform the actual query of the heat/cool setpoints in
      Celsius, without eco offset applied"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.TEMP_SETPOINTS_C_NO_ECO.value))

    @property
    def setpoint_heat_c_no_eco(self) -> float:
      """Returns the heat setpoint (without eco offset) by querying the
      remote controller."""
      ev = self._query_waiters.request(self.__do_query_setpoints_c_no_eco)
      ev.wait(1.0)
      return self._setpoint_heat_c_no_eco

    @property
    def setpoint_cool_c_no_eco(self) -> float:
      """Returns the cool setpoint (without eco offset) by querying the
      remote controller."""
      ev = self._query_waiters.request(self.__do_query_setpoints_c_no_eco)
      ev.wait(1.0)
      return self._setpoint_cool_c_no_eco

    def last_schedule_event(self, schedule: int, event: int) -> Optional[Dict[str, Any]]:
      """Returns last cached value of the schedule event, no query performed."""
      return self._schedule_events.get((schedule, event))

    def __do_query_schedule_event(self, schedule: int, event: int) -> None:
      """Helper to perform the actual query of a schedule event"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.SCHEDULE_EVENT.value),
        str(schedule), str(event))

    def get_schedule_event(self, schedule: int, event: int) -> Optional[Dict[str, Any]]:
      """Returns the schedule event details by querying the remote controller."""
      ev = self._query_waiters.request(
        lambda: self.__do_query_schedule_event(schedule, event))
      ev.wait(1.0)
      return self._schedule_events.get((schedule, event))

    def last_schedule_day_assignment(self, schedule: int) -> Optional[int]:
      """Returns last cached value of the schedule day assignment bitmap, no
      query performed."""
      return self._schedule_day_assignments.get(schedule)

    def __do_query_schedule_day_assignment(self, schedule: int) -> None:
      """Helper to perform the actual query of a schedule day assignment"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE, 
        self._integration_id, str(HVAC.Event.SCHEDULE_DAY_ASSIGNMENT.value),
        str(schedule))

    def get_schedule_day_assignment(self, schedule: int) -> Optional[int]:
      """Returns the schedule day assignment bitmap (Sunday=bit0..Saturday=bit6)
      by querying the remote controller."""
      ev = self._query_waiters.request(
        lambda: self.__do_query_schedule_day_assignment(schedule))
      ev.wait(1.0)
      return self._schedule_day_assignments.get(schedule)

    def last_fan_status(self) -> int:
      """Returns last cached value of the raw fan status, no query performed."""
      return self._fan_status

    def __do_query_fan_status(self) -> None:
      """Helper to perform the actual query of the fan status"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE,
        self._integration_id, str(HVAC.Event.FAN_STATUS.value))

    @property
    def fan_status(self) -> int:
      """Returns the raw fan status by querying the remote controller. Value
      semantics are undocumented; see last_fan_status()."""
      ev = self._query_waiters.request(self.__do_query_fan_status)
      ev.wait(1.0)
      return self._fan_status

    def last_single_setpoint_f(self) -> float:
      """Returns last cached value of the single setpoint (Fahrenheit), no
      query performed."""
      return self._single_setpoint_f

    def last_negative_drift_f(self) -> float:
      """Returns last cached value of the negative drift (Fahrenheit), no
      query performed."""
      return self._negative_drift_f

    def last_positive_drift_f(self) -> float:
      """Returns last cached value of the positive drift (Fahrenheit), no
      query performed."""
      return self._positive_drift_f

    def __do_query_single_setpoint_f(self) -> None:
      """Helper to perform the actual query of the single setpoint and drifts
      in Fahrenheit"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE,
        self._integration_id, str(HVAC.Event.SINGLE_SETPOINT_F.value))

    @property
    def single_setpoint_f(self) -> float:
      """Returns the single setpoint (Fahrenheit) by querying the remote
      controller."""
      ev = self._query_waiters.request(self.__do_query_single_setpoint_f)
      ev.wait(1.0)
      return self._single_setpoint_f

    def last_single_setpoint_c(self) -> float:
      """Returns last cached value of the single setpoint (Celsius), no
      query performed."""
      return self._single_setpoint_c

    def last_negative_drift_c(self) -> float:
      """Returns last cached value of the negative drift (Celsius), no
      query performed."""
      return self._negative_drift_c

    def last_positive_drift_c(self) -> float:
      """Returns last cached value of the positive drift (Celsius), no
      query performed."""
      return self._positive_drift_c

    def __do_query_single_setpoint_c(self) -> None:
      """Helper to perform the actual query of the single setpoint and drifts
      in Celsius"""
      self._lutron.send(Lutron.OP_QUERY, HVAC._CMD_TYPE,
        self._integration_id, str(HVAC.Event.SINGLE_SETPOINT_C.value))

    @property
    def single_setpoint_c(self) -> float:
      """Returns the single setpoint (Celsius) by querying the remote
      controller."""
      ev = self._query_waiters.request(self.__do_query_single_setpoint_c)
      ev.wait(1.0)
      return self._single_setpoint_c

class Output(LutronEntity):
  """This is the output entity in Lutron universe. This generally refers to a
  switched/dimmed load, e.g. light fixture, outlet, etc."""
  _CMD_TYPE = 'OUTPUT'
  _ACTION_ZONE_LEVEL = 1
  _ACTION_ZONE_FLASH = 5

  class Event(LutronEvent):
    """Output events that can be generated.

    LEVEL_CHANGED: The output level has changed.
        Params:
          level: new output level (float)
    """
    LEVEL_CHANGED = 1

  def __init__(self, lutron: Lutron, name: str, watts: int, output_type: str, integration_id: int, uuid: str) -> None:
    """Initializes the Output."""
    super(Output, self).__init__(lutron, name, uuid)
    self._watts = watts
    self._output_type = output_type
    self._level = 0.0
    self._query_waiters = _RequestHelper()
    self._integration_id = integration_id

    self._lutron.register_id(Output._CMD_TYPE, self)

  def __str__(self) -> str:
    """Returns a pretty-printed string for this object."""
    return 'Output name: "%s" watts: %d type: "%s" id: %d' % (
        self._name, self._watts, self._output_type, self._integration_id)

  def __repr__(self) -> str:
    """Returns a stringified representation of this object."""
    return str({'name': self._name, 'watts': self._watts,
                'type': self._output_type, 'id': self._integration_id})

  @property
  def id(self) -> int:
    """The integration id"""
    return self._integration_id

  @property
  def legacy_uuid(self) -> str:
    return '%d-0' % self.id

  def handle_update(self, args: List[str]) -> bool:
    """Handles an event update for this object, e.g. dimmer level change."""
    _LOGGER.debug("handle_update %d -- %s" % (self._integration_id, args))
    state = int(args[0])
    if state != Output._ACTION_ZONE_LEVEL:
      return False
    level = float(args[1])
    _LOGGER.debug("Updating %d(%s): s=%d l=%f" % (
        self._integration_id, self._name, state, level))
    self._level = level
    self._query_waiters.notify()
    self._dispatch_event(Output.Event.LEVEL_CHANGED, {'level': self._level})
    return True

  def _do_query_level(self) -> None:
    """Helper to perform the actual query the current dimmer level of the
    output. For pure on/off loads the result is either 0.0 or 100.0."""
    self._lutron.send(Lutron.OP_QUERY, Output._CMD_TYPE, self._integration_id,
            Output._ACTION_ZONE_LEVEL)

  def last_level(self) -> float:
    """Returns last cached value of the output level, no query is performed."""
    return self._level

  @property
  def level(self) -> float:
    """Returns the current output level by querying the remote controller."""
    ev = self._query_waiters.request(self._do_query_level)
    ev.wait(1.0)
    return self._level

  @level.setter
  def level(self, new_level: float) -> None:
    """Sets the new output level."""
    self.set_level(new_level)

  @staticmethod
  def _fade_time(seconds: Optional[float]) -> Optional[str]:
    if seconds is None:
      return None
    return str(timedelta(seconds=seconds))

  def set_level(self, new_level: float, fade_time_seconds: Optional[float] = None) -> None:
    """Sets the new output level."""
    if self._level == new_level:
      return
    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE, self._integration_id,
        Output._ACTION_ZONE_LEVEL, "%.2f" % new_level, self._fade_time(fade_time_seconds))
    self._level = new_level

  def flash(self, fade_time_seconds: Optional[float] = None) -> None:
    """Flashes the zone until a new level is set."""
    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE, self._integration_id,
        Output._ACTION_ZONE_FLASH, self._fade_time(fade_time_seconds))


## At some later date, we may want to also specify delay times
#  def set_level(self, new_level, fade_time_seconds, delay):
#    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE,
#        Output._ACTION_ZONE_LEVEL, new_level, fade_time, delay)

  @property
  def watts(self) -> int:
    """Returns the configured maximum wattage for this output (not an actual
    measurement)."""
    return self._watts

  @property
  def type(self) -> str:
    """Returns the output type. At present AUTO_DETECT or NON_DIM."""
    return self._output_type

  @property
  def is_dimmable(self) -> bool:
    """Returns a boolean of whether or not the output is dimmable."""
    return self.type not in ('NON_DIM', 'NON_DIM_INC', 'NON_DIM_ELV', 'EXHAUST_FAN_TYPE', 'RELAY_LIGHTING', 'SWITCHED_MOTOR', 'MOTOR', 'VENETIAN_BLIND') and not self.type.startswith('CCO_')


class _MotorizedOutput(Output):
  """Private base for outputs controlled via raise/lower/stop actions.

  Implements the three continuous-motion actions from the Lutron integration
  protocol OUTPUT command (actions 2, 3, 4). Concrete subclasses are `Shade`
  and `Motor`; user code should not instantiate this class directly.
  """
  _ACTION_RAISE = 2
  _ACTION_LOWER = 3
  _ACTION_STOP = 4

  def start_raise(self) -> None:
    """Starts continuously raising until a stop command is received."""
    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE, self._integration_id,
        _MotorizedOutput._ACTION_RAISE)

  def start_lower(self) -> None:
    """Starts continuously lowering until a stop command is received."""
    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE, self._integration_id,
        _MotorizedOutput._ACTION_LOWER)

  def stop(self) -> None:
    """Stops any in-progress raising or lowering."""
    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE, self._integration_id,
        _MotorizedOutput._ACTION_STOP)


class Shade(_MotorizedOutput):
  """Output entity for shades (OutputType=SYSTEM_SHADE or SIVOIA_QED) in the Lutron universe.

  Shades support continuous raise/lower/stop via the inherited
  `_MotorizedOutput` interface as well as direct level control via the
  standard `Output.set_level` / `level` API.
  """


class Motor(_MotorizedOutput):
  """Output entity for motors (OutputType=MOTOR).

  Motors -- used for drapes, projector screens, and similar loads -- share
  the raise/lower/stop wire protocol with shades but do NOT honor the
  OUTPUT "Set Zone Level" action (action 1) in practice. The integration
  protocol documentation claims motors accept level commands from 0-100,
  but field testing shows the repeater silently ignores them, so pylutron
  exposes motors as raise/lower/stop-only devices. Callers that need to
  drive a motor fully open or fully closed should use `start_raise` and
  `start_lower` directly.

  Accessing `level` to query the motor's current position still works:
  the repeater reports position updates as the motor travels, and those
  are processed by the inherited `Output.handle_update`.
  """

  def set_level(self, new_level: float, fade_time_seconds: Optional[float] = None) -> None:
    """Raises AttributeError: motors do not support direct level control.

    See the class docstring for the rationale. Use `start_raise`,
    `start_lower`, or `stop` instead.
    """
    raise AttributeError(
        "Motor does not support set_level; use start_raise, start_lower, or stop instead.")


class Blind(_MotorizedOutput):
  """Output entity for venetian blinds (OutputType=VENETIAN_BLIND) in the
  Lutron universe.

  Blinds support the continuous raise/lower/stop position actions inherited
  from `_MotorizedOutput`, plus a separate set of tilt actions for the
  slats: action 9 sets (or queries, with the OP_QUERY operator) the tilt
  level, actions 11 and 12 start raising or lowering the tilt, and action
  13 stops any in-progress tilt motion.

  Blinds honor the standard OUTPUT zone level action (action 1), so
  `set_level` / `level` work as usual, and the zone flash action
  (action 5) is handled gracefully by the hardware.
  """
  _ACTION_TILT = 9
  _ACTION_START_RAISE_TILT = 11
  _ACTION_START_LOWER_TILT = 12
  _ACTION_STOP_TILT = 13

  class Event(LutronEvent):
    """Blind events that can be generated.

    TILT_CHANGED: The blind's tilt level has changed.
        Params:
          tilt: new tilt level (float)
    """
    TILT_CHANGED = 1

  def __init__(self, lutron: Lutron, name: str, watts: int, output_type: str, integration_id: int, uuid: str) -> None:
    """Initializes the Blind."""
    super(Blind, self).__init__(lutron, name, watts, output_type, integration_id, uuid)
    self._tilt = 0.0
    self._tilt_waiters = _RequestHelper()

  def _do_query_tilt(self) -> None:
    """Helper to perform the actual query of the blind's current tilt level."""
    self._lutron.send(Lutron.OP_QUERY, Output._CMD_TYPE, self._integration_id,
        Blind._ACTION_TILT)

  def last_tilt(self) -> float:
    """Returns last cached value of the tilt level, no query is performed."""
    return self._tilt

  @property
  def tilt(self) -> float:
    """Returns the current tilt level by querying the remote controller."""
    ev = self._tilt_waiters.request(self._do_query_tilt)
    ev.wait(1.0)
    return self._tilt

  @tilt.setter
  def tilt(self, new_tilt: float) -> None:
    """Sets the new tilt level."""
    self.set_tilt(new_tilt)

  def set_tilt(self, new_tilt: float) -> None:
    """Sets the new tilt level."""
    if self._tilt == new_tilt:
      return
    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE, self._integration_id,
        Blind._ACTION_TILT, "%.2f" % new_tilt)
    self._tilt = new_tilt

  def start_raise_tilt(self) -> None:
    """Starts continuously raising the tilt until a stop command is received."""
    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE, self._integration_id,
        Blind._ACTION_START_RAISE_TILT)

  def start_lower_tilt(self) -> None:
    """Starts continuously lowering the tilt until a stop command is received."""
    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE, self._integration_id,
        Blind._ACTION_START_LOWER_TILT)

  def stop_tilt(self) -> None:
    """Stops any in-progress raising or lowering of the tilt."""
    self._lutron.send(Lutron.OP_EXECUTE, Output._CMD_TYPE, self._integration_id,
        Blind._ACTION_STOP_TILT)

  def handle_update(self, args: List[str]) -> bool:
    """Handles an event update for this object, e.g. a tilt level change."""
    if len(args) >= 2 and int(args[0]) == Blind._ACTION_TILT:
      tilt = float(args[1])
      _LOGGER.debug("Updating %d(%s): tilt=%f" % (
          self._integration_id, self._name, tilt))
      self._tilt = tilt
      self._tilt_waiters.notify()
      self._dispatch_event(Blind.Event.TILT_CHANGED, {'tilt': self._tilt})
      return True
    return super(Blind, self).handle_update(args)


class KeypadComponent(LutronEntity):
  """Base class for a keypad component such as a button, or an LED."""

  def __init__(self, lutron: Lutron, keypad: Keypad, name: str, num: int, component_num: int, uuid: str) -> None:
    """Initializes the base keypad component class."""
    super(KeypadComponent, self).__init__(lutron, name, uuid)
    self._keypad = keypad
    self._num = num
    self._component_num = component_num

  @property
  def id(self) -> int:
    """The integration id"""
    return self._keypad.id

  @property
  def number(self) -> int:
    """Returns the user-friendly number of this component (e.g. Button 1,
    or LED 1."""
    return self._num

  @property
  def component_number(self) -> int:
    """Return the lutron component number, which is referenced in commands and
    events. This is different from KeypadComponent.number because this property
    is only used for interfacing with the controller."""
    return self._component_num

  @property
  def legacy_uuid(self) -> str:
    return '%d-%d' % (self._keypad.id, self._component_num)

  def handle_update(self, action: int, params: List[int]) -> bool: # type: ignore[override]
    """Handle the specified action on this component."""
    _LOGGER.debug('Keypad: "%s" Handling "%s" Action: %s Params: %s"' % (
                  self._keypad.name, self.name, action, params))
    return False


class Button(KeypadComponent):
  """This object represents a keypad button that we can trigger and handle
  events for (button presses)."""
  _ACTION_PRESS = 3
  _ACTION_RELEASE = 4
  _ACTION_DOUBLE_CLICK = 6

  class Event(LutronEvent):
    """Button events that can be generated.

    PRESSED: The button has been pressed.
        Params: None

    RELEASED: The button has been released. Not all buttons
              generate this event.
        Params: None

    DOUBLE_CLICKED: The button was double-clicked. Not all buttons
              generate this event.
        Params: None
    """
    PRESSED = 1
    RELEASED = 2
    DOUBLE_CLICKED = 3

  def __init__(self, lutron: Lutron, keypad: Keypad, name: str, num: int, button_type: str, direction: Optional[str], uuid: str) -> None:
    """Initializes the Button class."""
    super(Button, self).__init__(lutron, keypad, name, num, num, uuid)
    self._button_type = button_type
    self._direction = direction

  def __str__(self) -> str:
    """Pretty printed string value of the Button object."""
    return 'Button name: "%s" num: %d type: "%s" direction: "%s"' % (
        self.name, self.number, self._button_type, self._direction)

  def __repr__(self) -> str:
    """String representation of the Button object."""
    return str({'name': self.name, 'num': self.number,
               'type': self._button_type, 'direction': self._direction})

  @property
  def button_type(self) -> str:
    """Returns the button type (Toggle, MasterRaiseLower, etc.)."""
    return self._button_type

  def press(self) -> None:
    """Triggers a simulated button press to the Keypad."""
    self._lutron.send(Lutron.OP_EXECUTE, Keypad._CMD_TYPE, self._keypad.id,
                      self.component_number, Button._ACTION_PRESS)

  def release(self) -> None:
    """Triggers a simulated button release to the Keypad."""
    self._lutron.send(Lutron.OP_EXECUTE, Keypad._CMD_TYPE, self._keypad.id,
                      self.component_number, Button._ACTION_RELEASE)

  def double_click(self) -> None:
    """Triggers a simulated button double_click to the Keypad."""
    self._lutron.send(Lutron.OP_EXECUTE, Keypad._CMD_TYPE, self._keypad.id,
                      self.component_number, Button._ACTION_DOUBLE_CLICK)

  def tap(self) -> None:
    """Triggers a simulated button tap to the Keypad."""
    self.press()
    self.release()

  def handle_update(self, action: int, params: List[int]) -> bool: # type: ignore[override]
    """Handle the specified action on this component."""
    _LOGGER.debug('Keypad: "%s" %s Action: %s Params: %s"' % (
                  self._keypad.name, self, action, params))
    ev_map = {
        Button._ACTION_PRESS: Button.Event.PRESSED,
        Button._ACTION_RELEASE: Button.Event.RELEASED,
        Button._ACTION_DOUBLE_CLICK: Button.Event.DOUBLE_CLICKED
    }
    if action not in ev_map:
      _LOGGER.debug("Unknown action %d for button %d in keypad %s" % (
          action, self.number, self._keypad.name))
      return False
    self._dispatch_event(cast(LutronEvent, ev_map[action]), {})
    return True


class Led(KeypadComponent):
  """This object represents a keypad LED that we can turn on/off and
  handle events for (led toggled by scenes)."""
  _ACTION_LED_STATE = 9

  # LED indicators states
  LED_OFF = 0
  LED_ON = 1
  LED_SLOW_FLASH = 2
  LED_FAST_FLASH = 3

  class Event(LutronEvent):
    """Led events that can be generated.

    STATE_CHANGED: The LED state has changed.
        Params:
          state: The integer value of the new LED state.
          0: Off, 1: On, 2: Slow Flash (1Hz), 3: Fast Flash (10Hz).
    """
    STATE_CHANGED = 1

  def __init__(self, lutron: Lutron, keypad: Keypad, name: str, led_num: int, component_num: int, uuid: str) -> None:
    """Initializes the Keypad LED class."""
    super(Led, self).__init__(lutron, keypad, name, led_num, component_num, uuid)
    self._state = Led.LED_OFF
    self._query_waiters = _RequestHelper()

  def __str__(self) -> str:
    """Pretty printed string value of the Led object."""
    return 'LED keypad: "%s" name: "%s" num: %d component_num: %d"' % (
        self._keypad.name, self.name, self.number, self.component_number)

  def __repr__(self) -> str:
    """String representation of the Led object."""
    return str({'keypad': self._keypad, 'name': self.name,
                'num': self.number, 'component_num': self.component_number})

  def _do_query_state(self) -> None:
    """Helper to perform the actual query for the current LED state."""
    self._lutron.send(Lutron.OP_QUERY, Keypad._CMD_TYPE, self._keypad.id,
            self.component_number, Led._ACTION_LED_STATE)

  @property
  def last_state(self) -> int:
    """Returns last cached value of the LED state, no query is performed."""
    return self._state

  @property
  def state(self) -> int:
    """Returns the current LED state by querying the remote controller."""
    ev = self._query_waiters.request(self._do_query_state)
    ev.wait(1.0)
    return self._state

  @state.setter
  def state(self, new_state: int) -> None:
    """Sets the new led state.

    new_state: int
    """
    if new_state not in [Led.LED_OFF, Led.LED_ON, Led.LED_SLOW_FLASH, Led.LED_FAST_FLASH]:
      raise ValueError("Invalid LED state: %s" % new_state)
    self._lutron.send(Lutron.OP_EXECUTE, Keypad._CMD_TYPE, self._keypad.id,
                      self.component_number, Led._ACTION_LED_STATE,
                      new_state)
    self._state = new_state

  def handle_update(self, action: int, params: List[int]) -> bool: # type: ignore[override]
    """Handle the specified action on this component."""
    _LOGGER.debug('Keypad: "%s" %s Action: %s Params: %s"' % (
                  self._keypad.name, self, action, params))
    if action != Led._ACTION_LED_STATE:
      _LOGGER.debug("Unknown action %d for led %d in keypad %s" % (
          action, self.number, self._keypad.name))
      return False
    elif len(params) < 1:
      _LOGGER.debug("Unknown params %s (action %d on led %d in keypad %s)" % (
          params, action, self.number, self._keypad.name))
      return False
    self._state = params[0]
    self._query_waiters.notify()
    self._dispatch_event(Led.Event.STATE_CHANGED, {'state': self._state})
    return True


class Keypad(LutronEntity):
  """Object representing a Lutron keypad.

  Currently we don't really do much with it except handle the events
  (and drop them on the floor).
  """
  _CMD_TYPE = 'DEVICE'

  def __init__(self, lutron: Lutron, name: str, keypad_type: str, location: str, integration_id: int, uuid: str) -> None:
    """Initializes the Keypad object."""
    super(Keypad, self).__init__(lutron, name, uuid)
    self._buttons: List[Button] = []
    self._leds: List[Led] = []
    self._components: Dict[int, KeypadComponent] = {}
    self._location = location
    self._integration_id = integration_id
    self._type = keypad_type

    self._lutron.register_id(Keypad._CMD_TYPE, self)

  def add_button(self, button: Button) -> None:
    """Adds a button that's part of this keypad. We'll use this to
    dispatch button events."""
    self._buttons.append(button)
    self._components[button.component_number] = button

  def add_led(self, led: Led) -> None:
    """Add an LED that's part of this keypad."""
    self._leds.append(led)
    self._components[led.component_number] = led

  @property
  def id(self) -> int:
    """The integration id"""
    return self._integration_id

  @property
  def legacy_uuid(self) -> str:
    return '%d-0' % self.id

  @property
  def type(self) -> str:
    """Returns the keypad type"""
    return self._type

  @property
  def location(self) -> str:
    """Returns the location in which the keypad is installed"""
    return self._location

  @property
  def buttons(self) -> Tuple[Button, ...]:
    """Return a tuple of buttons for this keypad."""
    return tuple(button for button in self._buttons)

  @property
  def leds(self) -> Tuple[Led, ...]:
    """Return a tuple of leds for this keypad."""
    return tuple(led for led in self._leds)

  def handle_update(self, args: List[str]) -> bool:
    """The callback invoked by the main event loop if there's an event from this keypad."""
    component = int(args[0])
    action = int(args[1])
    params = [int(x) for x in args[2:]]
    _LOGGER.debug("Updating %d(%s): c=%d a=%d params=%s" % (
        self._integration_id, self._name, component, action, params))
    if component in self._components:
      return self._components[component].handle_update(action, params)
    return False


class PowerSource(Enum):
  """Enum values representing power source, reported by queries to
  battery-powered devices."""

  # Values from ?HELP,?DEVICE,22
  UNINITIALIZED = -1
  UNKNOWN = 0
  BATTERY = 1
  EXTERNAL = 2

class BatteryStatus(Enum):
  """Enum values representing battery state, reported by queries to
  battery-powered devices."""

  # Values from ?HELP,?DEVICE,22 don't match the documentation, using what's in the doc.
  #?HELP says:
  # <0-NOT BATTERY POWERED, 1-DEVICE_BATTERY_STATUS_UNKNOWN, 2-DEVICE_BATTERY_STATUS_GOOD, 3-DEVICE_BATTERY_STATUS_LOW, 4-DEVICE_STATUS_MIA>5-DEVICE_STATUS_NOT_ACTIVATED>
  UNINITIALIZED = -1
  NORMAL = 1
  LOW = 2
  OTHER = 3  # not sure what this value means


class MotionSensor(LutronEntity):
  """Placeholder class for the motion sensor device.
  Although sensors are represented in the XML, all of the protocol
  happens at the OccupancyGroup level. To read the state of an area,
  use area.occupancy_group.
  """

  _CMD_TYPE = 'DEVICE'

  _ACTION_BATTERY_STATUS = 22

  class Event(LutronEvent):
    """MotionSensor events that can be generated.
    STATUS_CHANGED: Battery status changed
        Params:
          power: PowerSource
          battery: BatteryStatus
    Note that motion events are reported by OccupancyGroup, not individual
    MotionSensors.
    """
    STATUS_CHANGED = 1

  def __init__(self, lutron: Lutron, name: str, integration_id: int, uuid: str) -> None:
    """Initializes the motion sensor object."""
    super(MotionSensor, self).__init__(lutron, name, uuid)
    self._integration_id = integration_id
    self._battery = BatteryStatus.UNINITIALIZED
    self._power = PowerSource.UNINITIALIZED
    self._lutron.register_id(MotionSensor._CMD_TYPE, self)
    self._query_waiters = _RequestHelper()
    self._last_update: Optional[float] = None

  @property
  def id(self) -> int:
    """The integration id"""
    return self._integration_id

  @property
  def legacy_uuid(self) -> str:
    return str(self.id)

  def __str__(self) -> str:
    """Returns a pretty-printed string for this object."""
    return 'MotionSensor {} Id: {} Battery: {} Power: {}'.format(
        self.name, self.id, self.battery_status, self.power_source)

  def __repr__(self) -> str:
    """String representation of the MotionSensor object."""
    return str({'motion_sensor_name': self.name, 'id': self.id,
                'battery' : self.battery_status,
                'power' : self.power_source})

  @property
  def _update_age(self) -> float:
    """Returns the time of the last poll in seconds."""
    if self._last_update is None:
      return 1e6
    else:
      return time.time() - self._last_update

  @property
  def battery_status(self) -> BatteryStatus:
    """Returns the current BatteryStatus."""
    # Battery status won't change frequently but can't be retrieved for MONITORING.
    # So rate limit queries to once an hour.
    if self._update_age > 3600.0:
      ev = self._query_waiters.request(self._do_query_battery)
      ev.wait(1.0)
    return self._battery

  @property
  def power_source(self) -> PowerSource:
    """Returns the current PowerSource."""
    self.battery_status  # retrieved by the same query
    return self._power

  def _do_query_battery(self) -> None:
    """Helper to perform the query for the current BatteryStatus."""
    component_num = 1  # doesn't seem to matter
    self._lutron.send(Lutron.OP_QUERY, MotionSensor._CMD_TYPE, self._integration_id,
                             component_num, MotionSensor._ACTION_BATTERY_STATUS)

  def handle_update(self, args: List[str]) -> bool:
    """Handle the specified action on this component."""
    if len(args) != 6:
      _LOGGER.debug('Wrong number of args for MotionSensor update {}'.format(len(args)))
      return False
    _, action_str, _, power_str, battery_str, _ = args
    action = int(action_str)
    if action != MotionSensor._ACTION_BATTERY_STATUS:
      _LOGGER.debug("Unknown action %d for motion sensor {}".format(self.name))
      return False
    self._power = PowerSource(int(power_str))
    self._battery = BatteryStatus(int(battery_str))
    self._last_update = time.time()
    self._query_waiters.notify()
    self._dispatch_event(
      cast(LutronEvent, MotionSensor.Event.STATUS_CHANGED), {'power' : self._power, 'battery': self._battery})
    return True


class OccupancyGroup(LutronEntity):
  """Represents one or more occupancy/vacancy sensors grouped into an Area."""
  _CMD_TYPE = 'GROUP'
  _ACTION_STATE = 3

  class State(Enum):
    """Possible states of an OccupancyGroup."""
    UNINITIALIZED = -1
    OCCUPIED = 3
    VACANT = 4
    UNKNOWN = 255

  class Event(LutronEvent):
    """OccupancyGroup event that can be generated.
    OCCUPANCY: Occupancy state has changed.
        Params:
          state: an OccupancyGroup.State
    """
    OCCUPANCY = 1

  def __init__(self, lutron: Lutron, group_number: str, uuid: str) -> None:
    super(OccupancyGroup, self).__init__(lutron, "", uuid)
    self._area: Optional[Area] = None
    self._group_number = group_number
    self._integration_id: Optional[int] = None
    self._state = OccupancyGroup.State.UNINITIALIZED
    self._query_waiters = _RequestHelper()

  def _bind_area(self, area: Area) -> None:
    self._area = area
    self._integration_id = area.id
    if self._integration_id != 0:
      self._lutron.register_id(OccupancyGroup._CMD_TYPE, self)

  @property
  def id(self) -> int:
    """The integration id, which is the area's integration_id"""
    return self._integration_id or 0

  @property
  def legacy_uuid(self) -> str:
    assert self._area is not None
    return '%s-%s' % (self._area.id, self._group_number)

  @property
  def group_number(self) -> str:
    """The OccupancyGroupNumber"""
    return self._group_number

  @property
  def name(self) -> str:
    """Return the name of this OccupancyGroup, which is 'Occ' plus the name of the area."""
    assert self._area is not None
    return 'Occ {}'.format(self._area.name)

  @property
  def state(self) -> OccupancyGroup.State:
    """Returns the current occupancy state."""
    # Poll for the first request.
    if self._state == OccupancyGroup.State.UNINITIALIZED:
      ev = self._query_waiters.request(self._do_query_state)
      ev.wait(1.0)
    return self._state

  def __str__(self) -> str:
    """Returns a pretty-printed string for this object."""
    assert self._area is not None
    return 'OccupancyGroup for Area "{}" Id: {} State: {}'.format(
        self._area.name, self.id, self.state.name)

  def __repr__(self) -> str:
    """Returns a stringified representation of this object."""
    assert self._area is not None
    return str({'area_name' : self._area.name,
                'id' : self.id,
                'state' : self.state})

  def _do_query_state(self) -> None:
    """Helper to perform the actual query for the current OccupancyGroup state."""
    self._lutron.send(Lutron.OP_QUERY, OccupancyGroup._CMD_TYPE, self._integration_id or 0,
                             OccupancyGroup._ACTION_STATE)


  def handle_update(self, args: List[str]) -> bool:
    """Handles an event update for this object, e.g. occupancy state change."""
    action = int(args[0])
    if action != OccupancyGroup._ACTION_STATE or len(args) != 2:
      return False
    try:
      self._state = OccupancyGroup.State(int(args[1]))
    except ValueError:
      self._state = OccupancyGroup.State.UNKNOWN
    self._query_waiters.notify()
    self._dispatch_event(cast(LutronEvent, OccupancyGroup.Event.OCCUPANCY), {'state': self._state})
    return True


class Timeclock(LutronEntity):
  """Represents a Lutron timeclock: the repeater's internal schedule of named
  events.

  Timeclocks are parsed from the <Timeclocks> section of the repeater's XML
  database and exposed via Lutron.timeclocks. Events are stored as plain
  dicts (keyed by lowercased event name) and can be looked up by name
  (case-insensitive) and triggered on demand, which is how occupancy sensors
  that lack a programmatic "sensor off" command can be disabled/enabled from
  Home Assistant.

  The repeater's timeclock modes (e.g. Away, Normal, plus any custom modes
  the homeowner programmed) are parsed from the <TimeclockModes> section and
  exposed via the modes property. set_occupancy_sensor() uses a hardcoded
  mode name ('Occupancy Sensor Events') to identify the events that toggle
  occupancy sensors, keeping time-bound homeowner events out of scope.

  NOTE: The event number used on the wire corresponds to the EventNumber
  attribute in the repeater's XML database. Event numbers are project
  dependent and can shift if events are added/removed/reordered in the
  repeater program; always look events up by name rather than hard-coding
  numbers.
  """

  _CMD_TYPE = 'TIMECLOCK'
  _ACTION_EXECUTE_EVENT = 5
  _ACTION_SET_EVENT_ENABLED = 6
  _ACTION_SET_CURRENT_MODE = 1

  # The hardcoded timeclock mode name (matched case-insensitively against
  # each event's Mode attribute) whose events toggle occupancy sensors.
  OCCUPANCY_MODE_NAME = 'occupancy sensor events'

  # Maps the public state names accepted by set_occupancy_sensor() to the
  # event name suffix programmed in the repeater: '<prefix> <suffix>'.
  _STATE_SUFFIX: Dict[str, str] = {'on': 'On', 'off': 'Off', 'vacancy': 'Vac'}

  def __init__(self, lutron: Lutron, name: str, integration_id: int, uuid: str) -> None:
    super(Timeclock, self).__init__(lutron, name, uuid)
    self._integration_id = integration_id
    self._events: Dict[str, Dict[str, Any]] = {}
    self._modes: Dict[str, int] = {}
    self._mode_waiters = _RequestHelper()
    self._current_mode_index: Optional[int] = None
    self._lutron.register_id(Timeclock._CMD_TYPE, self)

  def __str__(self) -> str:
    return 'Timeclock name: "%s" id: %d events: %d' % (
        self._name, self._integration_id, len(self._events))

  def __repr__(self) -> str:
    return str({'name': self._name, 'id': self._integration_id,
                'events': len(self._events)})

  @property
  def id(self) -> int:
    """The integration id of the timeclock."""
    return self._integration_id

  @property
  def legacy_uuid(self) -> str:
    return '%d-0' % self.id

  @property
  def events(self) -> Tuple[Dict[str, Any], ...]:
    """Return the tuple of events in this timeclock, in XML order.

    Each event is a dict with the keys 'name', 'event_number', 'type',
    'time', 'variable_event', 'days', 'mode', and 'uuid'.
    """
    return tuple(self._events.values())

  @property
  def modes(self) -> Tuple[Tuple[str, int], ...]:
    """Return the timeclock modes as (name, index) tuples, sorted by index.

    Mode indexes are project dependent: they correspond to the Index
    attribute of each <TimeclockMode> in the repeater's XML database.
    """
    return tuple(sorted(((name, index) for name, index in self._modes.items()),
                        key=lambda pair: pair[1]))

  def add_mode(self, name: str, index: int) -> None:
    """Adds a timeclock mode. Only used during initial parsing."""
    key = name.lower()
    if key in self._modes:
      _LOGGER.warning("Duplicate timeclock mode %r in timeclock %r",
                      name, self._name)
      return
    self._modes[key] = index

  def mode_index(self, name: str) -> int:
    """Looks up a timeclock mode's index by name (case-insensitive).

    Raises LutronException if no mode with that name exists in this
    timeclock.
    """
    index = self._modes.get(name.lower())
    if index is None:
      available = ', '.join(sorted(self._modes))
      raise LutronException(
          "Timeclock mode %r not found in timeclock %r; available: %s" %
          (name, self._name, available))
    return index

  def _do_query_mode(self) -> None:
    """Helper to perform the actual query of the current timeclock mode.
    The repeater replies with ~TIMECLOCK,<id>,1,<mode index>."""
    self._lutron.send(Lutron.OP_QUERY, Timeclock._CMD_TYPE,
                      self._integration_id, Timeclock._ACTION_SET_CURRENT_MODE)

  @property
  def current_mode(self) -> Optional[str]:
    """Returns the current timeclock mode name by querying the controller.

    Returns None if the controller does not answer within the timeout. The
    mode is also tracked passively from any incoming ~TIMECLOCK mode
    responses, so switching modes on a physical keypad keeps this accurate.
    """
    ev = self._mode_waiters.request(self._do_query_mode)
    ev.wait(1.0)
    if self._current_mode_index is None:
      return None
    for name, index in self._modes.items():
      if index == self._current_mode_index:
        return name
    return None

  def add_event(self, event: Dict[str, Any]) -> None:
    """Adds an event that's part of this timeclock. Only used during
    initial parsing."""
    key = str(event.get('name', '')).lower()
    if key in self._events:
      _LOGGER.warning("Duplicate timeclock event name %r in timeclock %r",
                      event.get('name'), self._name)
      return
    self._events[key] = event

  def find_event(self, name: str) -> Dict[str, Any]:
    """Looks up an event by name (case-insensitive).

    Raises LutronException if no event with that name exists in this
    timeclock.
    """
    event = self._events.get(name.lower())
    if event is None:
      available = ', '.join(sorted(self._events))
      raise LutronException(
          "Timeclock event %r not found in timeclock %r; available: %s" %
          (name, self._name, available))
    return event

  def execute_event(self, name: str) -> None:
    """Triggers the named event's programmed actions immediately.

    This is fire-and-forget: the protocol provides no confirmation that the
    event ran.
    """
    event = self.find_event(name)
    self._lutron.send(Lutron.OP_EXECUTE, Timeclock._CMD_TYPE,
                      self._integration_id, Timeclock._ACTION_EXECUTE_EVENT,
                      event['event_number'])

  def set_event_enabled(self, name: str, enabled: bool) -> None:
    """Enables or disables the named event in the repeater's schedule."""
    event = self.find_event(name)
    self._lutron.send(Lutron.OP_EXECUTE, Timeclock._CMD_TYPE,
                      self._integration_id,
                      Timeclock._ACTION_SET_EVENT_ENABLED,
                      event['event_number'], 1 if enabled else 2)

  def _set_mode(self, mode: Union[str, int]) -> None:
    """Sets the current timeclock mode, by name (case-insensitive) or index.

    Sends #TIMECLOCK,<id>,1,<mode index> and updates the tracked current
    mode optimistically; the controller's own ~TIMECLOCK mode responses keep
    the tracked value authoritative.
    """
    if isinstance(mode, int):
      index = mode
    else:
      index = self.mode_index(mode)
    self._lutron.send(Lutron.OP_EXECUTE, Timeclock._CMD_TYPE,
                      self._integration_id,
                      Timeclock._ACTION_SET_CURRENT_MODE, index)
    self._current_mode_index = index

  @property
  def occupancy_sensor_events(self) -> Tuple[Dict[str, Any], ...]:
    """Return the events whose Mode attribute list contains the hardcoded
    occupancy mode name (case-insensitive). These are the events that
    toggle occupancy sensors; time-bound homeowner events programmed for
    other modes are excluded."""
    mode_name = Timeclock.OCCUPANCY_MODE_NAME.lower()
    events = []
    for event in self._events.values():
      modes = [m.strip().lower() for m in str(event.get('mode', '')).split(',')
               if m.strip()]
      if mode_name in modes:
        events.append(event)
    return tuple(events)

  def set_occupancy_sensor(self, prefix: str, state: str) -> None:
    """Sets an occupancy sensor (group)'s state by toggling the matching
    timeclock event.

    The event is resolved by name: '<prefix> <suffix>', where suffix is
    derived from state ('on' -> 'On', 'off' -> 'Off', 'vacancy' -> 'Vac'),
    matched case-insensitively among the events programmed for the hardcoded
    occupancy mode (OCCUPANCY_MODE_NAME) only. Events are addressed by their
    EventNumber on the wire, so event indexes that don't restart per mode
    are handled transparently.

    If the controller's current mode doesn't run the event (the event is
    mode-gated to another mode), the mode round-trip is handled internally:
    switch to the occupancy mode, execute the event, and restore the previous
    mode.
    """
    state_key = str(state).lower()
    if state_key not in Timeclock._STATE_SUFFIX:
      raise LutronException(
          "Unknown occupancy sensor state %r; expected one of: %s" %
          (state, ', '.join(sorted(Timeclock._STATE_SUFFIX))))
    target_name = '%s %s' % (prefix, Timeclock._STATE_SUFFIX[state_key])
    target_key = target_name.lower()
    event = None
    for candidate in self.occupancy_sensor_events:
      if str(candidate.get('name', '')).lower() == target_key:
        event = candidate
        break
    if event is None:
      available = ', '.join(sorted(str(c.get('name', ''))
                                   for c in self.occupancy_sensor_events))
      raise LutronException(
          "Occupancy sensor event %r not found in timeclock %r; available: %s" %
          (target_name, self._name, available))
    event_modes = set(m.strip().lower()
                      for m in str(event.get('mode', '')).split(',')
                      if m.strip())
    previous_mode = self.current_mode
    needs_wrap = previous_mode is None or previous_mode.lower() not in event_modes
    if needs_wrap:
      self._set_mode(Timeclock.OCCUPANCY_MODE_NAME)
    self._lutron.send(Lutron.OP_EXECUTE, Timeclock._CMD_TYPE,
                      self._integration_id,
                      Timeclock._ACTION_EXECUTE_EVENT,
                      event['event_number'])
    if needs_wrap and previous_mode is not None:
      self._set_mode(previous_mode)
    elif needs_wrap:
      _LOGGER.warning(
          "Current timeclock mode unknown; left timeclock %r in mode %r "
          "after firing occupancy event %r",
          self._name, Timeclock.OCCUPANCY_MODE_NAME, target_name)

  def handle_update(self, args: List[str]) -> bool:
    """Handles incoming ~TIMECLOCK responses. Tracks the current timeclock
    mode (action 1 responses); other responses are logged and dropped."""
    _LOGGER.debug("TIMECLOCK response for %r: %s" % (self._name, args))
    if len(args) >= 2 and args[0] == str(Timeclock._ACTION_SET_CURRENT_MODE):
      try:
        index = int(args[1])
      except ValueError:
        return True
      self._current_mode_index = index
      self._mode_waiters.notify()
    return True


class Area(object):
  """An area (i.e. a room) that contains devices/outputs/etc."""
  def __init__(self, lutron: Lutron, name: str, integration_id: int, occupancy_group: Optional[OccupancyGroup]) -> None:
    self._lutron = lutron
    self._name = name
    self._integration_id = integration_id
    if occupancy_group is None:
      occupancy_group = OccupancyGroup(lutron, "", "")
    self._occupancy_group = occupancy_group
    self._outputs: List[Output] = []
    self._keypads: List[Keypad] = []
    self._sensors: List[MotionSensor] = []
    self._occupancy_group._bind_area(self)

  def add_output(self, output: Output) -> None:
    """Adds an output object that's part of this area, only used during
    initial parsing."""
    self._outputs.append(output)

  def add_keypad(self, keypad: Keypad) -> None:
    """Adds a keypad object that's part of this area, only used during
    initial parsing."""
    self._keypads.append(keypad)

  def add_sensor(self, sensor: MotionSensor) -> None:
    """Adds a motion sensor object that's part of this area, only used during
    initial parsing."""
    self._sensors.append(sensor)

  @property
  def name(self) -> str:
    """Returns the name of this area."""
    return self._name

  @property
  def id(self) -> int:
    """The integration id of the area."""
    return self._integration_id

  @property
  def occupancy_group(self) -> OccupancyGroup:
    """Returns the OccupancyGroup for this area."""
    return self._occupancy_group

  @property
  def outputs(self) -> Tuple[Output, ...]:
    """Return the tuple of the Outputs from this area."""
    return tuple(output for output in self._outputs)

  @property
  def keypads(self) -> Tuple[Keypad, ...]:
    """Return the tuple of the Keypads from this area."""
    return tuple(keypad for keypad in self._keypads)

  @property
  def sensors(self) -> Tuple[MotionSensor, ...]:
    """Return the tuple of the MotionSensors from this area."""
    return tuple(sensor for sensor in self._sensors)
