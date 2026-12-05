# pairwise-video-preload-quota

## 领域

应用开发

## 主题

视频预加载与流量控制

## 说明

预加载按并发上限、策略按网络类型、缓冲按分片复用。

## 目录

- `mobile/__init__.py`
- `mobile/videopreload.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_videopreload.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
