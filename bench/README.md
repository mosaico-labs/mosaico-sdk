# Today's SDK and the new SDK: benchmark scripts

Python scripts written the way a user of the SDK would write them. Each one runs unchanged with today's SDK (0.10) and with the new one: both are imported as `mosaicolabs`, so the venv decides which SDK runs. Where the two APIs differ, the script picks the way that SDK is meant to be used.

## Scripts

Writing:

- `write_rows.py --kind K --rows N`: `push()` one message at a time.
- `write_batch.py --kind K --rows N`: `push_batch()` of Arrow batches, today's fastest way to write.
- `write_topics.py --topics T --rows N`: one sequence with T topics of mixed kinds, pushed round-robin like a recording.
- `write_images.py --format png|jpeg --frames F`: PNG encoded from raw pixels with `Image.from_linear_pixels`, or JPEG frames that are already compressed. Also prints the bytes written.

Reading:

- `read_rows.py --kind K --rows N --mode view|object`: iterates a topic.
  - `view`: reads one field of `msg.data`. The new SDK returns a view; today's SDK returns the object.
  - `object`: builds the whole object, with `msg.get_data()` (new) or `msg.get_data(Cls)` (today).
- `read_pandas.py --kind K --rows N`: one topic into a DataFrame. The new SDK uses `to_pandas()`; today's SDK uses `DataFrameExtractor` with its default 5-second windows, joined with `pd.concat`.
- `read_sequence.py --rows N`: the 7 small topics of a sequence together, through the sequence streamer.
- `read_windows.py --rows N`: 50 random time windows of the IMU topic, of up to 10k rows each.
- `read_threads.py --rows N --threads 1,2,4,8`: one thread per IMU topic, each with its own client.
- `read_images.py --format png|jpeg --frames F --cameras C`: whole image topics. One camera goes through the topic handler, more cameras through the sequence streamer.
- `extractor.py --rows N`: `DataFrameExtractor` on 4 topics, in both SDKs.
- `latency.py`: medians of connect, opening a topic, and the first message.

Support files:

- `_data.py`: kinds, sequence names, and the objects each script writes.
- `_prepare.py`: one-off extraction of the samples from the r2b bags.
- `_seed.py`: writes the sequences that the read scripts read.
- `_measure.py`: runs everything with both SDKs and writes the results.
- `encoder_ticks.py`: the user class, the same as in `drafts/tests`.

## Data

Kinds (`--kind`):

- Real messages from the NVIDIA r2b bags in `mosaico-sdk-rs-draft/local/assets`, up to 5,000 per kind, repeated with new timestamps to reach N rows:
  - `imu`: `sensor_msgs/Imu` → `IMU`;
  - `motion`: `nav_msgs/Odometry` → `MotionState`;
  - `battery`: `sensor_msgs/BatteryState` → `BatteryState`;
  - `ticks`: Isaac `EncoderTicks` → the user class `EncoderTicks`;
  - `joints`: `sensor_msgs/JointState` → `RobotJoint`;
  - `tf`: `tf2_msgs/TFMessage` → `FrameTransform`;
  - `camera_info`: `sensor_msgs/CameraInfo` → `CameraInfo`.
- Generated, because r2b has no laser or lidar:
  - `laser`: `LaserScan` with 1081 ranges and intensities;
  - `lidar`: `Lidar` with 32 × 1024 points (x, y, z, intensity, range, beam_id).
- Images: 64 real 640×480 RGB frames from the r2b galileo2 colour camera.
  - `png`: encoded by the SDK that writes them.
  - `jpeg`: encoded once with Pillow at quality 90. The compressed cameras in r2b are H.264, not JPEG.

The scripts build every object before starting the timer, except the PNG frames, whose encoding is part of the write. Messages are 1 ms apart.

Sequences read by the scripts (`_seed.py`):

- `bench_small_N`: the 7 small kinds, one topic each, N rows per topic.
- `bench_threads_N`: 8 IMU topics, N rows each.
- `bench_laser_N` and `bench_lidar_N`.
- `bench_png_F` and `bench_jpeg_F`: 8 cameras, F frames each.

They are written once, with today's SDK, and both SDKs read the same data. A sequence that already exists with the same rows and topics is kept. The write scripts delete their own sequence when they end.

## Running

You need:

- mosaicod, release build;
- today's SDK in `target/bench2/venv-old`;
- the new SDK in `target/bench2/venv-new`.

Both venvs use Python 3.12 and the same versions of the shared packages, listed in `target/bench2/constraints.txt`: pyarrow 24, pydantic 2.13, numpy 2.4, pandas 3.1 and pillow 13. pyarrow 24 has no wheels for Python 3.15. `target/bench2/BUILD.txt` says where each SDK comes from. `--old` and `--new` choose other venvs. `--sdks new` measures only the new SDK; the old venv still checks the seed sequences.

Commands:

```sh
python3 -B _measure.py --dry-run
python3 -B _measure.py
python3 -B _measure.py --only images --frames 1000
python3 -B _measure.py --only rows,pandas --rows 100000,1000000
python3 -B _measure.py --profile python --rows 1000000
```

What `_measure.py` does:

- prepares the data if it is missing (`target/bench-data/drafts-bench`, or `BENCH_DATA`);
- writes the missing sequences with today's SDK;
- runs every scenario with both SDKs: one warm-up, then `--repeat` runs in alternating order (a single run from 10M rows);
- before each run, waits until mosaicod is idle.

What it measures:

- time and CPU of the timed part, as printed by the script;
- CPU of mosaicod in that part (`/proc` on Linux, `ps` on macOS; only when mosaicod runs on the same machine);
- peak RSS of the script's process.

Results go to `notes/bench2/<date-time>/`, outside the repos: `results.jsonl`, `summary.md`, `run.log`, and `env.txt` with the versions of Python, the SDKs, the shared packages and mosaicod, plus the machine. `bench.md` sums up the runs of 2026-12-14; the `summary.md` of each run has every test.

Options:

- `--only`: groups, from `rows,lists,batch,topics,pandas,sequence,windows,threads,images,extractor,latency`.
- `--host` and `--port`: where mosaicod runs. The scripts read them from `MOSAICO_HOST` and `MOSAICO_PORT`.

A single script runs by hand from this folder, with today's SDK or with the new one:

```sh
../target/bench2/venv-old/bin/python -B read_rows.py --kind imu --rows 100000
../target/bench2/venv-new/bin/python -B read_rows.py --kind imu --rows 100000
```

## Profiles

`--profile` runs every scenario once under a profiler, instead of measuring it, and saves the profiles in `profiles/` next to the results. The times printed by those runs stay in `results.jsonl`, but the profiler slows them down.

- `--profile python`: pyinstrument, installed in both venvs, for both SDKs. It saves a `.pyisession` file, renders it as `.html` and `.txt`, showing the functions of the SDK, then compresses it to `.pyisession.gz`. To render it again: `gunzip -k <file>.pyisession.gz`, then `python -m pyinstrument --load <file>.pyisession -r html -o <file>.html`. pyinstrument runs inside the process, so it slows down code that makes many Python calls, today's SDK more than the new one, and it sees only the main thread. Use it to see where the time goes, not to compare times.
- `--profile native`: macOS `sample` on the new SDK, for the whole life of the process, every thread included. It shows the Rust functions of the binding by name, but not the Python functions.

Python profilers that read the process from outside, such as py-spy, need sudo on macOS.

mosaicod while a script runs:

- on macOS: `sample <pid> 10 -file mosaicod.txt`;
- on Linux: `perf record -g -p <pid> -- sleep 10`.

The release build has no symbols: build mosaicod with `--profile profiling` to see function names.
