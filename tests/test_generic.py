import enum
import random
from typing import Any, cast

import mosaicolabs.bridges.ros.data_ontology  # noqa: F401
import pyarrow as pa
import pytest
from mosaicolabs import GPS, IMU, CameraInfo, Header, Message, MosaicoField, Serializable, Unmodeled
from mosaicolabs.bridges.ros.data_ontology import FrameTransform, PointCloud2
from mosaicolabs.models.core.helpers import resolve_ontology_class
from pydantic import ValidationError

import mosaico_rs as m
from mosaico_rs._generic import spec_for
from mosaico_rs._reader import TopicHandler, open_topic
from mosaico_rs._schema import OntologySpec, served_schema, wire_schema
from mosaico_rs._views import Usage, _View, columns

POINT = pa.struct([pa.field("x", pa.float64()), pa.field("_hidden", pa.int32())])
TICKS_SCHEMA = pa.struct(
    [
        pa.field("stamp", pa.struct([pa.field("sec", pa.int32()), pa.field("nanosec", pa.uint32())])),
        pa.field("ticks", pa.list_(pa.int64())),
        pa.field("grid", pa.list_(pa.list_(pa.float32()))),
        pa.field("fixed", pa.list_(pa.float64(), 3)),
        pa.field("points", pa.list_(POINT)),
        pa.field("blob", pa.binary()),
        pa.field("raw_data", pa.string()),
        pa.field("_private", pa.int64()),
        pa.field("tags", pa.map_(pa.string(), pa.int32())),
        pa.field("label", pa.string(), nullable=False),
    ]
)
TICKS = resolve_ontology_class(ontology_tag="TestTicks", schema=TICKS_SCHEMA)


class FakeCore:
    def __init__(self, tag: str) -> None:
        self.ontology_tag = tag
        self.sequence_name = "seq"
        self.name = "/topic"
        self.serialization_format = "default"

    def ontology_schema(self) -> pa.Schema:
        return pa.schema([])


class UnknownFormat(FakeCore):
    @property
    def serialization_format(self) -> str:  # pyright: ignore[reportIncompatibleVariableOverride]
        raise m.ServerError("unknown serialization format")

    @serialization_format.setter
    def serialization_format(self, value: str) -> None:
        pass


def read(ontology: type[Serializable], rows: list[dict[str, Any]], sparse: bool = False) -> tuple[OntologySpec, pa.RecordBatch, list[Any]]:
    spec = spec_for(ontology)
    batch = pa.RecordBatch.from_pylist([{"timestamp_ns": i, **r} for i, r in enumerate(rows)], schema=wire_schema(ontology))
    usage = Usage()
    if sparse:
        usage.start(len(rows))
    cols = columns(batch, list(range(len(rows))), usage)
    return spec, batch, [spec.view(cols, i) for i in range(len(rows))]


def today(ontology: type[Serializable], batch: pa.RecordBatch, i: int) -> Serializable:
    row = {name: col[i].as_py(maps_as_pydicts="strict") for name, col in zip(batch.schema.names, batch.columns)}
    return Message._decode(ontology, **row).data


def random_value(rng: random.Random, field: pa.Field, null_p: float, empty_p: float) -> Any:
    t = field.type
    if field.nullable and rng.random() < null_p:
        return None
    if isinstance(t, pa.StructType):
        if rng.random() < empty_p:
            return {f.name: None for f in t}
        return {f.name: random_value(rng, f, null_p, empty_p) for f in t}
    if isinstance(t, pa.FixedSizeListType):
        return [random_value(rng, t.value_field, null_p, empty_p) for _ in range(t.list_size)]
    if isinstance(t, pa.ListType):
        return [random_value(rng, t.value_field, null_p, empty_p) for _ in range(rng.randint(0, 3))]
    if pa.types.is_boolean(t):
        return rng.random() < 0.5
    if pa.types.is_integer(t):
        return rng.randint(1, 8)
    if pa.types.is_floating(t):
        return rng.randint(-64, 64) / 4
    if pa.types.is_string(t):
        return "png" if field.name == "format" else rng.choice(["", "a", "xyz"])
    if pa.types.is_binary(t):
        return rng.randbytes(rng.randint(0, 8))
    raise TypeError(t)


def same_view(view: Any, obj: Any) -> None:
    for name in view._FIELDS:
        v = getattr(view, name)
        o = obj[name] if isinstance(obj, dict) else getattr(obj, name)
        if isinstance(v, _View):
            if o is not None:
                same_view(v, o)
        elif isinstance(v, tuple):
            assert o is not None and len(v) == len(o), name
            for a, b in zip(v, o):
                if isinstance(a, _View):
                    same_view(a, b)
                else:
                    assert (list(a) if isinstance(a, tuple) else a) == b, name
        else:
            assert v == o, name


def outcome(call: Any) -> tuple[Any, BaseException | None]:
    try:
        return call(), None
    except Exception as e:
        return None, e


def test_registered_sweep() -> None:
    rng = random.Random(5)
    registered = [Serializable._get_class_type(tag) for tag in sorted(Serializable._list_registered())]
    classes = [c for c in registered if c is not None and not issubclass(c, Unmodeled)]
    assert len(classes) >= 59
    same = 0
    for ontology in classes:
        struct = pa.struct(list(ontology.__msco_pyarrow_struct__))
        rows = [
            {f.name: random_value(rng, f, 0.3 if k % 2 else 0.05, 0.15 if k % 2 else 0.0) for f in struct}
            for k in range(80)
        ]
        for sparse in (False, True):
            spec, batch, views = read(ontology, rows, sparse)
            for i in range(19 if sparse else len(rows)):
                expected, theirs = outcome(lambda: today(ontology, batch, i))
                got, ours = outcome(lambda: spec.build(views[i]))
                if theirs is None:
                    assert ours is None, (ontology.__name__, i, ours)
                    assert got == expected and type(got) is type(expected), (ontology.__name__, i)
                    try:
                        same_view(views[i], got)
                    except m.SchemaError:
                        pass
                    same += 1
                elif isinstance(theirs, TypeError):
                    assert ours is None or isinstance(ours, (m.SchemaError, ValidationError)), (ontology.__name__, i)
                else:
                    assert isinstance(theirs, ValidationError), theirs
                    assert isinstance(ours, (m.SchemaError, ValidationError)), (ontology.__name__, i, got)
    assert same > 2000


def test_empty_structs() -> None:
    time = {"timestamp": {"seconds": None, "nanoseconds": None}, "frame_id": None, "sample_counter": None}
    vector = {"x": 1.0, "y": 2.0, "z": 3.0, "header": time}
    rows = [{"header": {"timestamp": None, "frame_id": None, "sample_counter": None}, "acceleration": vector, "angular_velocity": vector}] * 12
    for sparse in (False, True):
        spec, batch, views = read(IMU, rows, sparse)
        built = spec.build(views[0])
        assert built == today(IMU, batch, 0) and isinstance(built, IMU)
        assert built.header is None and built.acceleration.header is None
        assert isinstance(views[0].header, m.HeaderView)
    gps = [{"header": time, "position": {"x": 1.0, "y": 2.0, "z": 3.0, "header": time}}] * 12
    for sparse in (False, True):
        spec, batch, views = read(GPS, gps, sparse)
        built = spec.build(views[0])
        assert built == today(GPS, batch, 0) and isinstance(built, GPS)
        assert built.header is None and built.position.header is None


def test_all_null_row() -> None:
    spec, batch, (view,) = read(Header, [{"timestamp": None, "frame_id": None, "sample_counter": None}])
    with pytest.raises(TypeError):
        today(Header, batch, 0)
    assert spec.build(view) == Header()
    spec, _, (view,) = read(GPS, [{}])
    with pytest.raises(m.SchemaError, match="null in required field position at timestamp_ns=0"):
        spec.build(view)
    with pytest.raises(m.SchemaError, match="position"):
        view.position


def test_generic_views() -> None:
    camera = CameraInfo(
        height=2,
        width=3,
        distortion_model="plumb_bob",
        distortion_parameters=[0.1],
        intrinsic_parameters=[1.0] * 9,
        rectification_parameters=[0.0] * 9,
        projection_parameters=[2.0] * 12,
        header=Header(frame_id="cam"),
    )
    spec, _, (view,) = read(CameraInfo, [camera.model_dump()])
    assert type(view).__name__ == "CameraInfoView"
    assert view.intrinsic_parameters == (1.0,) * 9 and view.distortion_parameters == (0.1,)
    assert isinstance(view.header, m.HeaderView) and view.header.frame_id == "cam" and view.binning is None
    assert spec.build(view) == camera
    assert "intrinsic_parameters=(1.0," in repr(view)
    rows = [
        {"transforms": [{"translation": {"x": 1.0, "y": 2.0, "z": 3.0}, "rotation": {"x": 0.0, "y": 0.0, "z": 0.0, "w": 1.0}, "target_frame_id": "a"}]}
    ]
    spec, batch, (view,) = read(FrameTransform, rows)
    (item,) = view.transforms
    assert item.translation.x == 1.0 and item.rotation.w == 1.0 and item.target_frame_id == "a"
    assert spec.build(view) == today(FrameTransform, batch, 0)


def test_enum_and_required() -> None:
    field = {"name": "x", "offset": 0, "datatype": 7, "count": 1}
    cloud = {"height": 1, "width": 1, "fields": [field], "is_bigendian": False, "point_step": 4, "row_step": 4, "data": b"\0" * 4, "is_dense": True}
    spec, batch, (view,) = read(PointCloud2, [cloud])
    assert view.fields[0].datatype.value == 7
    assert spec.build(view) == today(PointCloud2, batch, 0)
    bad = {**cloud, "fields": [{**field, "datatype": 99}]}
    spec, _, (view,) = read(PointCloud2, [bad])
    with pytest.raises(m.SchemaError, match="unknown point field data type 99 in fields.datatype at timestamp_ns=0"):
        view.fields[0].datatype
    with pytest.raises(m.SchemaError, match="unknown point field data type 99 in fields.datatype"):
        spec.build(view)
    missing = {**cloud, "fields": [{**field, "name": None}]}
    spec, _, (view,) = read(PointCloud2, [missing])
    with pytest.raises(m.SchemaError, match="null in required field fields.name at timestamp_ns=0"):
        view.fields[0].name
    with pytest.raises(m.SchemaError, match="null in required field fields.name"):
        spec.build(view)


class DriveMode(enum.IntEnum):
    MANUAL = 1
    AUTO = 2


class Plan(Serializable):
    modes: list[DriveMode] = MosaicoField(description="Drive modes.")
    lanes: list[list[DriveMode]] | None = MosaicoField(default=None, description="Drive modes by lane.")


def test_enum_lists() -> None:
    rows = [{"modes": [1, 2], "lanes": [[2], [1, 2]]}, {"modes": [], "lanes": None}, {"modes": [3], "lanes": [[1], [4]]}]
    for sparse in (False, True):
        spec, batch, views = read(Plan, rows, sparse)
        assert views[0].modes == (DriveMode.MANUAL, DriveMode.AUTO)
        assert [type(mode) for mode in views[0].modes] == [DriveMode, DriveMode]
        assert views[0].lanes == ((DriveMode.AUTO,), (DriveMode.MANUAL, DriveMode.AUTO))
        assert {type(mode) for lane in views[0].lanes for mode in lane} == {DriveMode}
        assert spec.build(views[0]) == today(Plan, batch, 0)
        assert views[1].modes == () and views[1].lanes is None
        assert spec.build(views[1]) == today(Plan, batch, 1)
        with pytest.raises(m.SchemaError, match="unknown drive mode 3 in modes at timestamp_ns=2"):
            views[2].modes
        with pytest.raises(m.SchemaError, match="unknown drive mode 4 in lanes at timestamp_ns=2"):
            views[2].lanes


def test_unmodeled_views() -> None:
    full = {
        "stamp": {"sec": 1, "nanosec": 2},
        "ticks": [1, 2],
        "grid": [[1.0], [2.0, 3.0]],
        "fixed": [1.0, 2.0, 3.0],
        "points": [{"x": 1.5, "_hidden": 7}, None],
        "blob": b"ab",
        "raw_data": "text",
        "_private": 9,
        "tags": [("a", 1)],
        "label": "l",
    }
    empty = {"stamp": {"sec": None, "nanosec": None}, "grid": [], "points": [], "label": None}
    spec, batch, (view, blank) = read(TICKS, [full, empty])
    assert view._FIELDS == ("stamp", "ticks", "grid", "fixed", "points", "blob", "tags", "label")
    assert (view.ticks, view.grid, view.fixed) == ((1, 2), ((1.0,), (2.0, 3.0)), (1.0, 2.0, 3.0))
    assert view.points[0].x == 1.5 and view.points[1] is None and not hasattr(view.points[0], "_hidden")
    assert (view.blob, view.tags, view.label, view.stamp.sec) == (b"ab", {"a": 1}, "l", 1)
    assert view.raw_data["raw_data"] == "text" and view.raw_data["_private"] == 9
    expected = today(TICKS, batch, 0)
    assert isinstance(expected, Unmodeled) and view.raw_data == expected.raw_data
    built = spec.build(view)
    assert built == expected and type(built) is TICKS and isinstance(built, Unmodeled)
    built.raw_data["ticks"].append(3)
    view.raw_data["points"][0]["x"] = 0.0
    assert spec.build(view) == today(TICKS, batch, 0)
    assert isinstance(blank.stamp, _View) and blank.raw_data["stamp"] is None
    assert spec.build(blank) == today(TICKS, batch, 1)
    assert "blob=None" in repr(blank)
    with pytest.raises(m.SchemaError, match="null in required field label at timestamp_ns=1"):
        blank.label


def test_unmodeled_rules() -> None:
    with pytest.raises(m.OntologyMismatchError, match="pass ontology_type=GPS"):
        open_topic(lambda: FakeCore("GPS"), Unmodeled)  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.OntologyMismatchError, match="'IMU' data, not 'GPS'"):
        open_topic(lambda: FakeCore("IMU"), GPS)  # pyright: ignore[reportArgumentType]
    handler = open_topic(lambda: UnknownFormat("TestUnknownTag"), Unmodeled)  # pyright: ignore[reportArgumentType]
    assert repr(handler) == "TopicHandler('seq', '/topic', Unmodeled)"
    assert handler.ontology_type is Unmodeled and handler._resolved is None
    payload = [pa.field("value", pa.float64())]
    reader = handler._reader(pa.schema([pa.field("timestamp_ns", pa.int64(), nullable=False), *payload]))
    resolved = reader.spec.ontology
    assert issubclass(resolved, Unmodeled) and resolved.__ontology_tag__ == "TestUnknownTag"
    assert handler.ontology_type is resolved
    assert handler._reader(pa.schema([])).spec.ontology is resolved


def test_schema_drift() -> None:
    handler = TopicHandler(FakeCore("GPS"), GPS)  # pyright: ignore[reportArgumentType]
    assert handler._reader(wire_schema(GPS)).spec.ontology is GPS
    assert handler._reader(served_schema(GPS)).spec.ontology is GPS
    drift = [pa.field("lat", pa.float64()), pa.field("lon", pa.float64())]
    reader = handler._reader(pa.schema([pa.field("timestamp_ns", pa.int64(), nullable=False), *drift]))
    variant = reader.spec.ontology
    assert variant is not GPS and issubclass(variant, Unmodeled) and reader.spec.tag == "GPS"
    assert handler.ontology_type is GPS
    imu = TopicHandler(FakeCore("IMU"), IMU)  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.SchemaError, match="does not match IMU"):
        imu._reader(pa.schema([pa.field("timestamp_ns", pa.int64(), nullable=False), *drift]))


class BytesOnly(Serializable):
    payload: bytes


def test_binary_payloads() -> None:
    blobs = resolve_ontology_class(ontology_tag="TestBlobs", schema=pa.struct([pa.field("blob", pa.binary()), pa.field("x", pa.int64())]))
    empty = resolve_ontology_class(ontology_tag="TestEmpty", schema=pa.struct([]))
    for sparse in (False, True):
        spec, batch, views = read(blobs, [{"blob": b"ab", "x": 1}, {"blob": None, "x": 2}], sparse)
        assert [list(cast(Unmodeled, spec.build(v)).raw_data) for v in views] == [["blob", "x"], ["blob", "x"]]
        assert [spec.build(v) for v in views] == [today(blobs, batch, i) for i in range(2)]
        spec, batch, views = read(BytesOnly, [{"payload": b"abc"}], sparse)
        assert views[0].payload == b"abc" and spec.build(views[0]) == today(BytesOnly, batch, 0)
        spec, batch, views = read(empty, [{}, {}], sparse)
        assert [spec.build(v) for v in views] == [today(empty, batch, i) for i in range(2)]
        assert views[0].raw_data == {} and repr(views[0]) == "TestEmptyView()"


def test_duplicate_map_keys() -> None:
    maps = resolve_ontology_class(ontology_tag="TestMaps", schema=pa.struct([pa.field("tags", pa.map_(pa.string(), pa.int64())), pa.field("n", pa.int64())]))
    rows = [{"tags": [("a", 1), ("a", 2)] if i == 1 else [("a", i)], "n": i} for i in range(3)]
    for sparse in (False, True):
        spec, batch, views = read(maps, rows, sparse)
        assert spec.build(views[0]) == today(maps, batch, 0) and spec.build(views[2]) == today(maps, batch, 2)
        with pytest.raises(KeyError):
            spec.build(views[1])
        with pytest.raises(KeyError):
            views[1].tags
        assert views[1].n == 1 and views[2].tags == {"a": 2}


def test_read_only_values() -> None:
    item = pa.struct([pa.field("x", pa.float64())])
    nested = resolve_ontology_class(
        ontology_tag="TestNested",
        schema=pa.struct([
            pa.field("ll", pa.list_(pa.list_(item))),
            pa.field("lm", pa.list_(pa.map_(pa.string(), pa.int64()))),
            pa.field("mm", pa.map_(pa.string(), pa.list_(pa.int64()))),
        ]),
    )
    row = {"ll": [[{"x": 1.0}, None], None, []], "lm": [[("k", 2)]], "mm": [("a", [1, 2])]}
    spec, batch, (view,) = read(nested, [row])
    assert view.ll[0][0].x == 1.0 and view.ll[0][1] is None and view.ll[1:] == (None, ())
    assert view.lm == ({"k": 2},) and view.mm == {"a": (1, 2)}
    with pytest.raises(TypeError):
        view.mm["b"] = (3,)  # pyright: ignore[reportIndexIssue]
    with pytest.raises(TypeError):
        view.lm[0]["k"] = 3  # pyright: ignore[reportIndexIssue]
    assert spec.build(view) == today(nested, batch, 0)


def test_nested_list_nulls() -> None:
    scan = Serializable._get_class_type("MultiEchoLaserScan")
    assert scan is not None
    fields = {f.name: f for f in scan.__msco_pyarrow_struct__}
    row = {name: random_value(random.Random(1), f, 0.0, 0.0) for name, f in fields.items()}
    row["ranges"] = [[1.0, None]]
    spec, _, (view,) = read(scan, [row])
    with pytest.raises(m.SchemaError, match="null in required field ranges at timestamp_ns=0"):
        view.ranges
    with pytest.raises(m.SchemaError, match="null in required field ranges at timestamp_ns=0"):
        spec.build(view)


def test_list_views() -> None:
    item = pa.struct([pa.field("x", pa.int64())])
    views_cls = resolve_ontology_class(
        ontology_tag="TestListViews",
        schema=pa.struct([pa.field("v", pa.list_view(pa.int64())), pa.field("p", pa.large_list_view(item))]),
    )
    spec, batch, (view, blank) = read(views_cls, [{"v": [1, 2], "p": [{"x": 3}]}, {"v": None, "p": []}])
    assert view.v == (1, 2) and view.p[0].x == 3 and blank.p == ()
    first = cast(Unmodeled, spec.build(view))
    first.raw_data["v"].append(9)
    assert spec.build(view) == today(views_cls, batch, 0) and spec.build(blank) == today(views_cls, batch, 1)
