# scanpack

`scanpack` 是一个纯 Python 标准库实现的扫描原页归档库，支持跨进程发布、替换、撤下、整理，以及带版本快照的只读复核句柄。

## 用法

```python
import scanpack

writer = scanpack.open_writer("/path/to/archive")

page_a = bytes([0x10]) * 4096
page_b = bytes([0x20]) * 4096

version = writer.publish("run-001", [page_a, page_b])
# version 是归档内全局单调递增的发布版号

reader = scanpack.open_reader("/path/to/archive", "run-001")
assert reader.read(0) == page_a
assert reader.read(1) == page_b
reader.close()

writer.drop("run-001")
reclaimed = writer.compact()  # 本次实际删除的唯一原页字节数
used = writer.usage()         # 当前 objects/ 中最终页对象占用的字节数
```

约束：

- `run_id` 必须是非空字符串。
- 每批包含 1 至 64 页；每页必须恰好 4096 字节。
- 非法页数或页长抛出 `ValueError`，且不会修改已有批次。
- 当前目录缺少 `run_id` 时，`open_reader` 抛出 `KeyError(run_id)`。
- 关闭后的 `Reader.read(i)` 抛出 `KeyError(i)`；重复 `close()` 安全。
- `read(i)` 使用从零开始的页下标。

## 持久性与并发模型

归档目录中的关键数据：

- `state.json`：当前 `run_id -> version_id` 映射和全局 `next_version`。
- `versions/v<version>.json`：不可变批次清单，保存有序页的 SHA-256。
- `objects/<ab>/<sha256>.page`：内容寻址的不可变 4096 字节页；相同内容只保存一份。
- `readers/<reader-id>.json`：仍未关闭读者的快照租约，同时持有 `flock`。
- `.scanpack.lock`：序列化发布、撤下、打开读者和整理的元数据临界区。

发布先写齐并 fsync 所有内容页和版本清单，最后通过临时文件加 `os.replace` 原子替换 `state.json`。因此尚未返回的发布要么完整生效，要么停留在旧状态；已返回的发布、撤下和整理结果在 `SIGKILL` 后重开目录仍保持。

读者打开时会固定当前版本的页哈希并持有各页文件描述符，同时写入持久租约。之后即使同名批次被替换或撤下，甚至控制进程被强停并由新进程重开，该读者仍读取打开时的完整版本。`compact()` 的 GC 根包括所有当前版本和所有仍持有租约锁的读者版本；租约文件缺失或读者进程已退出并释放锁时，其旧页才会被回收。

`usage()` 统计最终内容页文件的实际字节数。64 个当前批次各 64 页且只使用 64 种固定内容时，整理后恰好为 `64 × 4096 = 262144` 字节，低于题目允许的 `64 × 4096 + 131072`。撤下全部批次并关闭全部读者后再次 `compact()`，`usage()` 为 0。

## 检查与演示

```bash
python3 -B -m unittest discover -s tests
python3 -B scripts/demo.py
```

`tests/test_scanpack.py` 包含参数校验、快照隔离、去重上限、GC、线程并发、多进程读者、`SIGKILL` 后重开和跨进程整理场景。`scripts/demo.py` 会实际运行上述关键场景并在失败时以非零状态退出。

运行清单见 `.pointwise-runtime.json`。
