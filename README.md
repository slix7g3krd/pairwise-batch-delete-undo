# pairwise-batch-delete-undo

## 领域

应用开发

## 主题

批量删除与撤销

## 说明

删除按事务、选择按快照、撤销按限时。

## 目录

- `web/__init__.py`
- `web/batchdel.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_batchdel.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
