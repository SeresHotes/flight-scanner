"""Уплотнение старых файлов озера.

Ссылка на покупку (`link`) нужна только свежим снимкам: в ней уникальные токены поиска
Aviasales (~40 % файла), и через пару дней она всё равно протухает. Файл старше
LAKE_REPACK_AFTER_HOURS переписывается тем же ключом: link = null, zstd сильнее. Схема,
порядок и границы row group прежние: индекс серий ссылается на (файл, row group), а
динамика читает только row group'ы нужных дней. Замер 12.12.2026: на диске (поверх
сжатия ZFS) файл становится в ~2,3 раза меньше."""
import io

import pyarrow as pa
import pyarrow.parquet as pq

LEVEL = 9


def repack_bytes(data: bytes) -> bytes:
    """Тот же файл без ссылок: row group в row group, остальные колонки как были."""
    pf = pq.ParquetFile(pa.BufferReader(data))
    schema = pf.schema_arrow
    li = schema.get_field_index("link")
    sink = io.BytesIO()
    with pq.ParquetWriter(sink, schema, compression="zstd", compression_level=LEVEL) as w:
        for i in range(pf.num_row_groups):
            t = pf.read_row_group(i)
            if li >= 0:
                t = t.set_column(li, schema.field(li), pa.nulls(t.num_rows, schema.field(li).type))
            w.write_table(t, row_group_size=max(t.num_rows, 1))
    return sink.getvalue()
