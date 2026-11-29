# a733-npu-yolov5-mjpeg — Smart Door Detection & Alert System

Autonomous, fully local door monitor on a Radxa Cubie A7Z (Allwinner A733,
3 TOPS NPU). A quantized YOLOv5s model runs on-device; when a `person`,
`dog`, or `cat` is seen with high confidence, the dashboard flashes a live
alert — no cloud, no external APIs, no accounts.

## V1 starting point and scope

The initial starting repository for V1 is [`testingElectroBAI/smart-door`](https://github.com/testingElectroBAI/smart-door).
V1 keeps the local NPU detection approach and adds improvements in the user
interface, recording workflow, and supporting dashboard behavior.

### Problems V1 solves

- Makes door alerts easier to understand with a clearer live dashboard and
  event history.
- Preserves useful footage around detections instead of providing live video
  only.
- Makes recordings manageable with status, playback, download, locking,
  renaming, and deletion controls.
- Keeps detection and recording on the device for a self-contained system.

### V1 features

- Live MJPEG video with debounced person, dog, and cat alerts over SSE.
- Detection-triggered recording with pre-roll, post-roll, segmentation, and
  storage limits.
- Recording list, thumbnails, frame index, playback/download, locking,
  renaming, and deletion.
- Night-vision mode, board-temperature status, optional USB recording
  fallback, and optional pan-servo control.
- Optional HTTP Basic Auth for the dashboard.

## How it works

```
/dev/video0 -> [yolov5_demo_a733: capture -> NPU -> draw -> classify -> encode]
                                  |
                                  |  SOCK_SEQPACKET, one message per frame:
                                  |  header{alerts} + JPEG bytes (see docs/PROTOCOL.md)
                                  v
                        [stream_server.py ingest thread]
                          - keeps latest JPEG for MJPEG
                          - debounces per-class hits -> enter/update/clear events
                                  |
                    +-------------+--------------+
                    v                            v
            /stream.mjpeg                 /alert-stream (SSE)
         multipart/x-mixed-replace     event: enter/update/clear/status
                    |                            |
                    +------------+----------------+
                                 v
                        browser dashboard (/)
                 live video + flashing border + alert log
```

1. `yolov5_demo_a733` (vendor demo, patched) captures a frame, runs YOLOv5
   on the NPU, draws boxes, and accumulates per-class hit counts + max
   confidence for `person`/`dog`/`cat` (`src/alert_meta.h`).
2. `FrameSink` (`src/stream_out.h`) pushes the JPEG + a small binary alert
   header in one non-blocking `sendmsg()` over `/tmp/yolo_frames.sock`.
   Full wire format: [`docs/PROTOCOL.md`](docs/PROTOCOL.md).
3. `server/stream_server.py` ingests that stream on a background thread,
   serves the latest frame as MJPEG, and turns raw per-frame hits into
   stable `enter`/`update`/`clear` alert events (debounced, so NPU flicker
   doesn't spam the UI) pushed live to the browser over SSE.
4. The dashboard (`/`) is a single embedded HTML page: live video on the
   left with a flashing border when something's detected, a scrolling
   timestamped event log on the right, driven entirely by vanilla JS
   `EventSource` — no page reloads, no frontend build step.

## Repository layout

| Path | Role |
|---|---|
| `src/alert_meta.h` | Target-class matching + per-frame hit/confidence accumulator |
| `src/stream_out.h` | `FrameSink`: non-blocking JPEG+alert push, lazy reconnect |
| `server/stream_server.py` | Socket ingest, debounce logic, Flask routes, embedded dashboard |
| `patches/apply_patch.sh` | Hooks the alert pipeline into the vendor `yolov5_post.cpp` |
| `patches/HOOK_SNIPPET.cpp` | Reference for the manual hook, if auto-patch can't find its marker |
| `scripts/deploy.sh` | Build machine: cross-build + `scp` to the board |
| `scripts/run_board.sh` | Board: start server + detector, respawn on crash |
| `tools/mock_producer.py` | Hardware-free protocol-accurate test producer |
| `docs/PROTOCOL.md` | Wire format spec |
| `docs/DEPLOYMENT.md` | Full step-by-step runbook, prerequisites through first alert |

Vendor code (`awnpu_model_zoo`) is **not** included — see `.gitignore`. Get
it from the Radxa docs.

## Detected classes

The stock YOLOv5s model sees all 80 COCO classes and still draws boxes for
all of them (unchanged). Only `person`, `dog`, and `cat` are wired into the
**alert** pipeline — see `alert::id_from_label()` in `src/alert_meta.h` if
you want to alert on more classes.

## Install

### 1. Build machine (x86_64, cross toolchain per Radxa docs)

```bash
git clone <this-repo>
cd a733-npu-yolov5-mjpeg

# hook the alert pipeline into the vendor example
patches/apply_patch.sh <zoo>/examples/yolov5

# build, then build + ship to the board:
ZOO_EXAMPLE=<zoo>/examples/yolov5 BOARD=radxa@<board-ip> scripts/deploy.sh
```

`apply_patch.sh` is best-effort (vendor source drifts across zoo releases —
see its header comment). If it can't find its marker line, follow
`patches/HOOK_SNIPPET.cpp` by hand; it's a 3-line change.

`deploy.sh` builds, then copies `yolov5_demo_a733`, `stream_server.py`, and
`run_board.sh` into `~/deploy` on the board.

### 2. Board (first time only)

```bash
sudo apt install -y python3-flask     # Python >= 3.8
```

Also copy the `.nb` model and the NPU shared libraries into `~/deploy`
(both come from the zoo's deploy tarball).

## Run

On the board:

```bash
cd ~/deploy && ./run_board.sh
```

Then open `http://<board-ip>:8090/` in a **browser** (VLC's MJPEG demuxer is
pickier than a browser's `<img>` tag).

### Optional: Tailscale access

Tailscale lets you open the dashboard from another device on your tailnet
without exposing port 8090 to the public internet.

On the board:

```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
tailscale ip -4
```

Keep `run_board.sh` running, then open `http://<tailscale-ip>:8090/` from a
device signed in to the same tailnet. Keep the dashboard LAN-only unless your
Tailscale ACLs and device access are configured; the dashboard itself has no
authentication or TLS.

For optional Tailscale SSH access to the board, enable it during setup:

```bash
sudo tailscale up --ssh
ssh radxa@<board-name-or-tailscale-ip>
```

## Screenshots

![Live dashboard](docs/screenshots/live-dashboard.png)

![Recordings list](docs/screenshots/recordings-list.png)

![Recording player](docs/screenshots/recording-player.png)

![Live recording](docs/screenshots/recording-live.png)

![Empty recordings view](docs/screenshots/recordings-empty.png)

![Locked recording](docs/screenshots/recordings-locked.png)

### Configuration (environment variables)

| Variable | Where | Default | Purpose |
|---|---|---|---|
| `NB` | `run_board.sh` | `yolov5s_rt_uint8_a733.nb` | Model file passed to the binary |
| `PORT` | `stream_server.py` | `8090` | HTTP port |
| `YOLO_SOCK` | `stream_server.py` | `/tmp/yolo_frames.sock` | Unix socket path (must match `FrameSink`'s path) |
| `ALERT_MIN_HITS` | `stream_server.py` | `2` | Consecutive frames needed to fire an `enter` event |
| `ALERT_CLEAR_AFTER` | `stream_server.py` | `2.0` | Seconds of absence before a `clear` event fires |
| `ZOO_EXAMPLE` | `deploy.sh` | *(required)* | Path to `<zoo>/examples/yolov5` |
| `BOARD` | `deploy.sh` | `radxa@192.168.1.35` | SSH target for deployment |

Tune `alert::kConfThresh` in `src/alert_meta.h` (default `0.50`) if alerts
fire too eagerly or too rarely on your camera.

## Test without hardware

```bash
python3 -m pip install flask pillow   # pillow optional, only for --image-free mode
python3 server/stream_server.py &
python3 tools/mock_producer.py --fps 15
```

Open `http://localhost:8090/`. `mock_producer.py` speaks the exact same
protocol as the real binary and loops through a 24 s scripted scenario
(empty → person → empty → dog+person → cat → empty), so you can verify the
flashing border, alert cards, and log entries end-to-end. See
[`docs/PROTOCOL.md`](docs/PROTOCOL.md) for the format it emits.

## Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| Page loads but the image is blank | NPU binary isn't pushing frames yet. Check `run_board.sh` is running and the model/libs are in `~/deploy`. |
| Nothing at `:8090` | Server not running, or a firewall blocks the port. `curl -I http://<board-ip>:8090/`. |
| Stream works in a browser but not VLC | Use a browser; VLC's MJPEG demuxer is stricter. |
| No alerts even though boxes are drawn | Detection confidence is under `alert::kConfThresh` — lower it in `src/alert_meta.h`. |
| Alerts flicker on/off rapidly | Raise `ALERT_MIN_HITS` and/or `ALERT_CLEAR_AFTER`. |
| `patch did not apply cleanly` | Vendor `yolov5_post.cpp` differs from what `apply_patch.sh` expects — apply `patches/HOOK_SNIPPET.cpp` by hand. |
| `SyntaxError` starting the server | Python older than 3.8 (the server uses `:=`-adjacent syntax elsewhere; keep to 3.8+). |

## Known limits

- "Stranger" detection means *any person in frame* — YOLOv5 doesn't do
  identity recognition. Distinguishing known people from strangers would
  need an added face-recognition stage.
- Single producer connection: one detector process at a time.
- No auth, no TLS on the HTTP dashboard — LAN only, put it behind a reverse
  proxy if you need to expose it further.
- The vendor `main.cpp` writes every captured frame to disk before
  inference; moving that to `/dev/shm` (or passing the `cv::Mat` directly)
  is the next easy FPS win.

## Credits

NPU runtime, model zoo, and `yolov5s_rt_uint8_a733.nb` are Allwinner/Radxa's.
This repo covers the streaming + alerting glue (MIT, see `LICENSE`).
