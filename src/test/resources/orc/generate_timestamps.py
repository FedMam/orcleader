"""Regenerate the independent ORC fixture with PyArrow 21.0.0 (not the Java harness)."""
from pathlib import Path
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.orc as orc

assert pa.__version__ == '21.0.0'
values = [-315619200000001, -315619200000000, -315619199999999,
          -2000001, -2000000, -1999999, -1001000, -1000001, -1000000,
          -999999, -999000, -1001, -1000, -999, -1, 0, 1, 999, 1000,
          1001, 999000, 999999, 1000000, 1000001, 1001000,
          1999999, 2000000, 2000001, 1704067200000001, None]
table = pa.table({'ts': pa.array(values, pa.timestamp('us')),
                  'instant_ts': pa.array(values, pa.timestamp('us', tz='UTC')),
                  'aligned_ms': pa.array([value // 1000 if value is not None else None
                                          for value in values], pa.timestamp('ms')),
                  'constant_ts': pa.array([-315619199999999] * len(values), pa.timestamp('us')),
                  'expected_us': pa.array(values, pa.int64())})
target = Path(__file__).with_name('timestamps-before-epoch.orc')
orc.write_table(table, target, compression='zstd')
read_back = orc.read_table(target)
for name in ['ts', 'instant_ts']:
    assert pc.cast(pc.cast(read_back[name], table.schema.field(name).type), pa.int64()).to_pylist() == values
print(target.name, target.stat().st_size, 'bytes;', len(values), 'rows')
