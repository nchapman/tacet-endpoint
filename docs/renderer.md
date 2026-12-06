# tacet-endpoint Reference

## CLI Flags

Both single-dash (`-flag`) and double-dash (`--flag`) forms are supported.

| Flag | Default | Description |
| --- | --- | --- |
| `-serve ADDR` | *(none)* | Bind endpoint HTTP server to a LAN IPv4:port or interface:port (e.g. `en0:49152`, `192.168.1.10:49152`). |
| `-room ROOM` | value of `-name` | OpenHome `Product:1` room name. |
| `-name NAME` | `Tacet Endpoint` | OpenHome device name. |
| `-controller CIDR` | *(allow any LAN peer)* | Optional trusted controller IPv4 address or CIDR allowlist (comma-separated, e.g. `192.168.1.0/24`). |
| `-advertise-host IP` | `-serve` bind IP, or outbound probe IP for wildcard binds | Override the IPv4 advertised in SSDP announcements and description/HTTP URLs. |
| `-songcast-interface IP` | `-serve` bind IP | Explicit local IPv4 for the Songcast sender socket bind and the Songcast receiver interface. Must be assigned to a local interface. |
| `-songcast-channel N` | *(unicast, `ohm://` disabled)* | Bind the Songcast sender as multicast OHM channel `N` (0–65535) instead of unicast; the sender URI becomes `ohm://239.253.<hi>.<lo>:51970`. |
| `-device ID` | `auto` | Output target: `auto`, `coreaudio/<uid>` (macOS), `alsa/<name>` (Linux), `wasapi/<id>` (Windows), `null`, or `pcm/<path>`. |
| `-exclusive` | `false` | Request exclusive hardware output (macOS CoreAudio hog mode + physical format switching, Linux ALSA `hw:`, Windows WASAPI Exclusive). |
| `-volume 0-100` | hardware level, else `30` (exclusive) / `100` (shared) | Initial volume level. |
| `-uuid UUID` | derived from hostname | Stable OpenHome UDN override. |
| `-no-ssdp` | `false` | Disable UDP multicast SSDP announcements; use the printed `TACET_OPENHOME_URL`. |
| `-no-sender` | `false` | Disable the Songcast `Sender:1` multi-room transmitter. |
| `-list-devices` | `false` | Print available output device IDs and exit. |
| `-version` | `false` | Print version and exit. |

## Startup Markers

When `-serve` starts, `tacet-endpoint` prints machine-readable lines to stdout:

- `TACET_OPENHOME_URL=http://<ip>:<port>/description.xml`
- `TACET_SONGCAST_URL=ohu://<ip>:<port>` *(omitted with `-no-sender`)*

## OpenHome Media device

Unless `-no-ssdp` is set, the endpoint advertises one `urn:av-openhome-org:device:Source:1` device over SSDP.

- Device XML: `/description.xml`
- Services:
  - `urn:av-openhome-org:service:Product:1` — sources: `Playlist` and `Songcast` (`Receiver`)
  - `urn:av-openhome-org:service:Playlist:1` — device-side gapless playlist, repeat, shuffle
  - `urn:av-openhome-org:service:Info:1` — live codec, sample rate, bit depth, bitrate, lossless flag, and DIDL metadata
  - `urn:av-openhome-org:service:Time:1` — track count, duration, elapsed seconds
  - `urn:av-openhome-org:service:Volume:1` — shared hardware/software volume and mute
  - `urn:av-openhome-org:service:Receiver:1` — Songcast follower receiver (`ohz://` / `ohu://`)
  - `urn:av-openhome-org:service:Sender:1` — Songcast leader transmitter tapping pre-gain Q31 PCM from `tacet-audio` *(unless `-no-sender`)*

## Source selection and volume

`Playlist.Play` selects the Playlist source; `Receiver.Play` selects Songcast. Switching sources stops playback on the previous source. OpenHome `Volume:1` controls volume and mute for both sources through the same `tacet-audio` player.
