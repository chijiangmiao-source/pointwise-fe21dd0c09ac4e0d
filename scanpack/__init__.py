"""scanpack public API.

Example::

    import scanpack

    writer = scanpack.open_writer("archive.d")
    version = writer.publish("core-001", [page_0, page_1])

    reader = scanpack.open_reader("archive.d", "core-001")
    assert reader.read(0) == page_0
    reader.close()

    writer.compact()
    print(writer.usage())
"""

from ._core import (
    MAX_PAGES,
    PAGE_SIZE,
    Reader,
    ScanpackError,
    Writer,
    open_reader,
    open_writer,
)

__all__ = [
    "MAX_PAGES",
    "PAGE_SIZE",
    "Reader",
    "ScanpackError",
    "Writer",
    "open_reader",
    "open_writer",
]

__version__ = "1.0.0"
