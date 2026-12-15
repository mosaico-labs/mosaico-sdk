# Old SDK vs new SDK

Runs of 2026-12-14, made with the scripts in this folder (see `README.md`), except the new SDK's one-by-one writes: they come from runs of the new SDK alone on 2026-12-15, after a fix that made them faster. The full results of each run are in `notes/bench2/`, outside the repos.

| Operation | Data | Old SDK | New SDK | Speedup |
|---|---|---:|---:|---:|
| Write messages one by one | 1M IMU messages | 59.7 s · 17k msg/s | 1.48 s · 678k msg/s | 40x |
| Write camera frames as PNG | 1,000 frames, 640×480 | 5.4 s · 184 frames/s | 1.4 s · 712 frames/s | 3.9x |
| Read, accessing fields (`msg.data`) | 1M IMU messages | 28.0 s · 36k msg/s | 0.41 s · 2.4M msg/s | 69x |
| Read as full objects (`get_data()`) | 1M IMU messages | 28.1 s · 36k msg/s | 3.35 s · 300k msg/s | 8.4x |
| Read a whole sequence | 7 topics, 7M messages | 3 min 11 s · 37k msg/s | 6.1 s · 1.1M msg/s | 31x |
| Load a topic into pandas | 1M IMU rows | 0.91 s · 1.1M rows/s | 0.51 s · 2.0M rows/s | 1.8x |
| DataFrameExtractor | 4 topics, 4M rows | 10.3 s · 390k rows/s | 4.3 s · 940k rows/s | 2.4x |
| Read PNG images from 8 cameras | 8,000 frames, 5.1 GB | 2.01 s · 2.5 GB/s | 1.62 s · 3.2 GB/s | 1.2x |

| Message type | Write | Read (`msg.data`) | Read (`get_data()`) |
|---|---:|---:|---:|
| IMU | 40x | 69x | 8.4x |
| MotionState | 69x | 48x | 9.2x |
| BatteryState | 48x | 44x | 7.7x |
| EncoderTicks | 20x | 12x | 5.8x |
| RobotJoint | 26x | 22x | 7.1x |
| FrameTransform | 52x | 33x | 6.7x |
| CameraInfo | 41x | 82x | 8.6x |

**Notes**
- **Setup:** Apple M5, Python 3.12, pyarrow 24, mosaicod running locally. Median of 3 runs (6 for images), alternating between the two SDKs. Old SDK: mosaicolabs 0.10.0.
- **Code:** both SDKs run the same Python scripts; where the APIs differ, each SDK is used the way it is meant to be. No direct Rust calls.
- **Data:** real messages from NVIDIA's r2b dataset (up to 5,000 per type) and 64 real 640×480 camera frames, repeated with new timestamps up to the sizes in the table.
- **`msg.data` reads** access one field per message.
- **Image reads** are bound by the server. The new SDK also uses less memory there: about 250 MB, against 330 MB–1.8 GB for the old one.
- **Not fully drop-in:** `msg.data` is now a lazy view and `get_data()` builds the full object, some calls that returned `None` now raise an exception, and `get_data(type)` is deprecated.
- **Loading a topic into pandas:** the old SDK uses `DataFrameExtractor` with its default 5-second windows, joined with `pd.concat`; the new SDK uses `to_pandas()`. Here the new SDK has a higher memory peak: 1.7 GB against 1.2 GB.
