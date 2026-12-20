# Art-Net Router

English | [Русский](README.ru.md)

A small Art-Net router with a web interface. It receives Art-Net on one or more local interfaces and forwards each universe as **unicast** to the node you choose, with its own output rate per route. It also discovers nodes, records and plays back shows, and keeps your routes working when a node changes IP (for example Wi-Fi to Ethernet).

The core is a single Python file and uses only the standard library.

## Features

**Routing**
- Route by *(source interface, universe)* to *(destination IP, universe)*.
- Per-route output rate: pass-through, a fixed rate (the last frame keeps repeating for a few seconds after the input stops), or a rate cap.
- Live statistics: receive and send rates, who is sending which universe, and a live view of the DMX channels on any input or route.

**Node discovery**
- Polls the network with ArtPoll and lists every node and port it finds. Add a route straight from a discovered node.
- Shows online or offline state and how often each node really announces itself.
- Reads the node's `NodeReport` to show the **connection type** (Wi-Fi, Ethernet, AP, no link) and the **Wi-Fi signal level** (dBm and 0 to 4 bars, coloured green, yellow or red).
- A node that switches between Wi-Fi and Ethernet keeps one entry, matched by MAC address.

**Follow device**
- A route can be bound to a node by name or by MAC address. When the node reappears on another IP, the route moves to the new address automatically.
- With a MAC binding the switch happens within about a second or two. While any route follows a device, the router polls once per second instead of once every three seconds.

**Presets, recording and shows**
- Snapshot the current DMX state of chosen universes as a preset and play it back with an optional fade.
- Record incoming Art-Net together with a music file (mp3 or wav) and play the show back, with loop and transitions.
- Record only a chosen channel range (for example channels 1 to 16). With **Add layer**, a recording plays with its music while you record another device on other channels. Every layer is kept separately and listed with its channels and universes, so any layer can be switched off, renamed or deleted later. The layer and the show start together on the first change in the layer's channels.
- A player can either replace live input or act only as a backup that takes over when the live input goes silent (the delay is configurable).
- Export and import shows as a zip file.

**Web interface and system integration**
- Web UI on `127.0.0.1:8080` by default. It can be opened to the whole network, with an optional password for other devices. This PC never needs the password.
- Optional tray icon (open the UI, start with Windows, quit).
- Network helpers (Windows, asks for administrator rights):
  - Add or remove extra IP addresses on existing adapters from the UI.
  - Create and remove **Microsoft loopback adapters** with a chosen name, IP and prefix. This gives you virtual Art-Net interfaces on the same PC, for example to run software that must send to a separate address. Created adapters are added to the router's interface list and can be removed again from the UI, but only the ones created by the router.
- Only one copy can run at a time.

## Requirements

- Python 3.11 or newer is recommended. It gives an accurate sleep timer on Windows.
- No packages are needed for the core.
- Optional: `pip install pystray pillow` for the tray icon.
- Windows is the main target. Music playback, adapter management and autostart use Windows features.
- Creating loopback adapters needs administrator rights and internet access the first time, because it installs the `LoopbackAdapter` PowerShell Gallery module.

## Quick start

```
python artnet_router.py
```

Open the address printed in the console (default `http://127.0.0.1:8080`).

The configuration is stored in `artnet_router.json` next to the script. When packed as an `.exe` it is stored in `%APPDATA%\ArtNetRouter`.

To build a standalone `ArtNetRouter.exe`, run `build_exe.bat`.

GitHub Actions also builds the Windows executable on pushes and pull requests; download it from the workflow run's artifacts. Publishing a release through GitHub builds the release tag and attaches the executable to that release. The workflow can also be started manually from the Actions tab.

## Ports

| Port | Use |
|------|-----|
| UDP 6454 | Art-Net |
| TCP 8080 | Web interface (configurable) |

## Compatible nodes

Any Art-Net node works. For the Wi-Fi and Ethernet indicator the node has to put a status text into the `NodeReport` field of its ArtPollReply in this format:

```
#0001 [0012] OK WiFi -62dBm 3/4
#0001 [0012] OK ETH
#0001 [0012] OK AP
#0001 [0012] OK no link
```

This is what the ESP32 and ESP8266 Art-Net DMX node firmware sends. Nodes with another report format are still listed, just without the link badge.

## Security

When network access is enabled, anyone who can open the page can control everything the router does. Set a password on a shared network.

## License

This project is licensed under the [MIT License](https://opensource.org/license/mit).

MIT allows the project to be freely used, copied, modified, and distributed, including for commercial use, provided that the copyright notice and license text are retained. The software is provided “as is,” without warranties.
