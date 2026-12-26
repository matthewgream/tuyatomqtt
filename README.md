# tuyatomqtt

Tuya devices (smart plugs and switches, Smart Life's) to MQTT and back, on the local network: each device's state, retained,
so a subscription gets them all at once and then their changes; each change as it happens; and requests to turn one on or
off, or to cycle it (off, then on again: a network switch, a router). Written for a power-metering plug that powers a PoE
switch, and another; it handles any Tuya device with a switch, and publishes what any other says.

One of a small family of single-purpose *tomqtt bridges (smarthqtomqtt, lgthinqtomqtt, plejdtomqtt, ...) that share a config
convention.

## How it works

Only the devices configured are bridged, each over a connection of its own kept open by
[tinytuya](https://github.com/jasonacox/tinytuya): what a device says (its switch turned at the plug, say) comes as it happens,
and every `poll` seconds its power is measured afresh and its whole state asked for. The connection is alive while those are
answered; one that isn't is opened again, waiting longer each time (to 5 min). Nothing goes through Tuya's cloud while it runs.

A device's address is found from its own broadcasts, so a new DHCP lease is followed: 3.1-3.4 devices say they're there on UDP
6666/6667 every few seconds; a 3.5 only when asked, so a discovery request goes out every 30 s, answered on 7000. A device
says nothing while it's connected to, so the address it last said is kept. `ip.<name>` fixes one that can't be found.

**A device takes one local connection at a time.** While the bridge runs, other local tools (tinytuya scripts, Home
Assistant's local Tuya) can't reach the devices it bridges: they go through MQTT instead. The Smart Life app is unaffected
(it uses the cloud).

### Keys and data points

Each device has a local key, made when it's paired, and data points (dps) numbered by its maker: 1 the switch, 19 the power in
tenths of a watt, and so on. Both come from Tuya's cloud, once: `make sync` lists the account's devices and keeps them, with
their keys and what their data points mean (names, units, scale), in the state directory, root only. Again whenever a device is
added, or paired anew (its key changes). It needs a Tuya IoT platform project linked to the Smart Life account (the tinytuya
wizard's: its `tinytuya.json`, kept by `make cloud FROM=...`), whose free IoT Core subscription has to be extended every few
months (iot.tuya.com, Cloud, Cloud Services, IoT Core, Extend Trial Period) - only for a sync: the bridge itself never asks it.

## Topics

| topic | | |
|---|---|---|
| `tuya/devices/<name>` | retained | each device: `{"id","name","label","order","actions":[...],"confirm","cycle_seconds","off_minutes","product","model","ip","version","available","on","countdown","power_w","voltage_v","current_ma","values":{...},"ts"}`, at start, on each change and every `refresh`; one no longer configured, cleared |
| `tuya/events` | | `{"type":"switch","device","on","was"}`, `{"type":"available","device","available","why"}`, `{"type":"request","ok",...}` |
| `tuya/status` | retained | `online` / `offline` (its will), said again every `refresh` |
| `tuya/request` | | `{"device":"<name or id>","action":"on|off|toggle|cycle"}`, a cycle with `"seconds":3-600` if not `cycle-seconds` |

`values` is every data point by its code (`switch_1`, `cur_power`, `add_ele`, ...), scaled (`cur_power` 55 is 5.5 W); one that
isn't known is `dp_<n>`. `on`, `countdown` and the power fields are there only for a device that has them. `add_ele` is the
energy (kWh) the plug has counted since it last told the cloud, not a meter's total: an energy total is the power's, over time.

**A cycle** turns the device off, then sets its own countdown, which turns it on again after the seconds: so it comes back even
if the bridge stops, or loses the device, meanwhile (a switch's change can end a countdown on some firmware, so it's set apart,
once the device is off). A few seconds after it should have, if it isn't on, the bridge turns it on itself. A device with no
countdown is turned on by the bridge.

**Off if left on:** `off-minutes.<name>` sets the device's own countdown each time it's turned on - asked here, at its button, or
in the app - so it turns itself off after so many minutes, even if the bridge stops meanwhile. A request to turn it on while it's
on begins its time again. (A device found on as the bridge connects is given the time then, unless it's counting down already.)

**For its clients:** each device says how it's to be shown and pressed, from the config - its `label.<name>` (else its name),
its actions, `confirm.<name>=true` (a press to be confirmed: the client asks it, the bridge doesn't), its off-minutes and cycle -
and its place in the config (`order`), so a client can make a button of each as it comes: a device added here is one there,
with nothing changed in the client. A device taken out of the config has its retained topic cleared as the bridge starts.

`actions.<name>` holds a device to some of the actions: `on,cycle` for a network switch that's never to be left off, none for
one that's only watched. Requests for others are refused (an event says so).

## Settings

A key=value file (`--config`, default `tuyatomqtt.cfg`; installed as `/etc/default/tuyatomqtt` from `tuyatomqtt.<host>.cfg`
if there is one), each also a `--key value` flag:

| | default | |
|---|---|---|
| `mqtt-server` | `mqtt://localhost` | |
| `mqtt-client` | `tuyatomqtt` | a random suffix is added |
| `mqtt-topic` | `tuya` | |
| `state-dir` | `/var/lib/tuyatomqtt` | `devices.json` (the sync's) and `cloud.json`, root only |
| `device.<id>` | | a device bridged, and its topic name |
| `ip.<name>` | | its address, if not found |
| `actions.<name>` | all | `on,off,toggle,cycle`, or some, or none |
| `off-minutes.<name>` | | turned off if left on so long (by its countdown: at most 1440) |
| `cycle-seconds.<name>` | `cycle-seconds` | its cycle's seconds off |
| `label.<name>` | its name | for clients: as it's shown |
| `confirm.<name>` | | for clients: `true`, a press to be confirmed |
| `poll` | `60` | seconds between asking each device's power and state (10 at least) |
| `refresh` | `3600` | seconds between publishing each device and the status anyway, on the clock |
| `cycle-seconds` | `15` | a cycle's off, unless asked (3-600) |
| `debug` | `false` | each event logged too (never tinytuya's debug: it has the keys) |

## Install

```
make                                   # the venv
make cloud FROM=/path/to/tinytuya.json # once: the IoT platform project's key
make sync                              # the account's devices: their ids for device.<id>=<name>
vi tuyatomqtt.$(hostname).cfg          # from tuyatomqtt.cfg: the devices, their names and actions
make test                              # a run in the foreground
make install                           # /etc/default/tuyatomqtt, and the service
```

Not affiliated with Tuya.
