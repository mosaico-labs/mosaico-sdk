import importlib.util
import io
import os
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from PIL import Image as PILImage

from encoder_ticks import EncoderTicks
from mosaicolabs import IMU, CameraInfo, CompressedImage, Header, Image, ImageFormat, MotionState, RobotJoint, Time
from mosaicolabs.bridges.ros.data_ontology import BatteryState, FrameTransform
from mosaicolabs.models.futures import LaserScan, Lidar

HOST = os.environ.get("MOSAICO_HOST", "localhost")
PORT = int(os.environ.get("MOSAICO_PORT", "6726"))
DATA = Path(os.environ.get("BENCH_DATA", Path(__file__).resolve().parents[1] / "target/bench-data/drafts-bench"))
NEW_SDK = importlib.util.find_spec("mosaicolabs._core") is not None

SEED = 42
DATA_VERSION = 1
START_NS = 1_700_000_000_000_000_000
STEP_NS = 1_000_000

SMALL = ("imu", "motion", "battery", "ticks", "joints", "tf", "camera_info")
LISTS = ("laser", "lidar")
IMAGES = ("png", "jpeg")
CAMERAS = 8
THREAD_TOPICS = 8
WIDTH = 640
HEIGHT = 480

ONTOLOGY = {
    "imu": IMU,
    "motion": MotionState,
    "battery": BatteryState,
    "ticks": EncoderTicks,
    "joints": RobotJoint,
    "tf": FrameTransform,
    "camera_info": CameraInfo,
    "laser": LaserScan,
    "lidar": Lidar,
    "png": Image,
    "jpeg": CompressedImage,
}

USE = {
    "imu": lambda data: data.acceleration.x,
    "motion": lambda data: data.pose.position.x,
    "battery": lambda data: data.voltage,
    "ticks": lambda data: data.left_ticks,
    "joints": lambda data: data.positions[0],
    "tf": lambda data: data.transforms[0].translation.x,
    "camera_info": lambda data: data.width,
    "laser": lambda data: data.ranges[540],
    "lidar": lambda data: data.x[0],
    "png": lambda data: len(data.data),
    "jpeg": lambda data: len(data.data),
}


def home(kind: str) -> str:
    return "small" if kind in SMALL else kind


def sequence_name(what: str, rows: int) -> str:
    return f"bench_{what}_{rows}"


def sequence_topics(what: str) -> dict:
    if what == "small":
        return {f"/{kind}": kind for kind in SMALL}
    if what == "threads":
        return {f"/imu_{index}": "imu" for index in range(THREAD_TOPICS)}
    if what in IMAGES:
        return {f"/camera_{index}": what for index in range(CAMERAS)}
    return {f"/{what}": what}


def topic_name(kind: str) -> str:
    return "/camera_0" if kind in IMAGES else f"/{kind}"


def pool(kind: str) -> list:
    if kind in SMALL:
        ontology = ONTOLOGY[kind]
        return [ontology.model_validate(row) for row in pq.read_table(DATA / f"{kind}.parquet").to_pylist()]
    if kind == "laser":
        return laser_scans()
    if kind == "lidar":
        return lidar_scans()
    if kind == "png":
        return [png_image(frame) for frame in raw_frames()]
    return [CompressedImage(data=frame, format=ImageFormat.JPEG) for frame in jpeg_frames()]


def table(kind: str) -> pa.Table:
    schema = pa.schema(list(ONTOLOGY[kind].__msco_pyarrow_struct__))
    return pq.read_table(DATA / f"{kind}.parquet").cast(schema)


def raw_frames() -> list:
    return [frame.tobytes() for frame in np.load(DATA / "frames.npy")]


def png_image(frame: bytes) -> Image:
    return Image.from_linear_pixels(data=frame, stride=3 * WIDTH, height=HEIGHT, width=WIDTH, encoding="rgb8")


def jpeg_frames() -> list:
    frames = []
    for pixels in np.load(DATA / "frames.npy"):
        buffer = io.BytesIO()
        PILImage.fromarray(pixels).save(buffer, format="JPEG", quality=90)
        frames.append(buffer.getvalue())
    return frames


def laser_scans(count: int = 64) -> list:
    rng = np.random.default_rng(SEED)
    angles = np.linspace(-2.356194, 2.356194, 1081)
    scans = []
    for index in range(count):
        ranges = 4.0 + 1.5 * np.cos(2 * angles) + 0.3 * np.sin(7 * angles + index / 5)
        ranges = ranges + rng.normal(0.0, 0.01, angles.size)
        stamp = Time(seconds=index // 40, nanoseconds=index % 40 * 25_000_000)
        scans.append(
            LaserScan(
                header=Header(timestamp=stamp, frame_id="laser"),
                angle_min=-2.356194,
                angle_max=2.356194,
                angle_increment=0.004363323,
                time_increment=1.736e-05,
                scan_time=0.025,
                range_min=0.023,
                range_max=30.0,
                ranges=np.clip(ranges, 0.023, 30.0).astype(np.float32).tolist(),
                intensities=rng.uniform(100.0, 3000.0, angles.size).astype(np.float32).tolist(),
            )
        )
    return scans


def lidar_scans(count: int = 16) -> list:
    rng = np.random.default_rng(SEED)
    beams, columns = 32, 1024
    elevation = np.deg2rad(np.linspace(-22.5, 22.5, beams))[:, None]
    azimuth = np.linspace(0.0, 2 * np.pi, columns, endpoint=False)[None, :]
    beam_id = np.repeat(np.arange(beams), columns).tolist()
    scans = []
    for index in range(count):
        distance = 6.0 + 3.0 * np.sin(3 * azimuth + index / 4) + rng.normal(0.0, 0.02, (beams, columns))
        stamp = Time(seconds=index // 10, nanoseconds=index % 10 * 100_000_000)
        scans.append(
            Lidar(
                header=Header(timestamp=stamp, frame_id="lidar"),
                x=(distance * np.cos(elevation) * np.cos(azimuth)).astype(np.float32).ravel().tolist(),
                y=(distance * np.cos(elevation) * np.sin(azimuth)).astype(np.float32).ravel().tolist(),
                z=(distance * np.sin(elevation)).astype(np.float32).ravel().tolist(),
                intensity=rng.uniform(0.0, 1000.0, beams * columns).astype(np.float32).tolist(),
                range=distance.astype(np.float32).ravel().tolist(),
                beam_id=beam_id,
            )
        )
    return scans
