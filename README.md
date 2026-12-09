> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# cone_crush_align

露天采矿圆锥破碎机闭边排料（CSS）与主机电流微批分片聚合及多机过载预警参数对齐服务。

## 运行要求

- Python 3.11+（仅使用标准库，无第三方运行时依赖）
- 数据持久化：SQLite WAL 模式

## 快速验证

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m cone_crush_align.cli demo
PYTHONPATH=src python3 -m cone_crush_align.cli bench --items 1500 --batch-size 50
PYTHONPATH=src python3 -m cone_crush_align.cli fault-replay
PYTHONPATH=src python3 -m cone_crush_align.cli window-replay
PYTHONPATH=src python3 -m cone_crush_align.cli window-bench --items 1000 --segment-size 50
```

`window-replay` 完整演示本任务的接续上报链路：分段乱序到达、同段重试与跨段重复不重复入账、掉线重连后补报进入结算、空槽/超窗读数剔除、乱序补齐后分段归并与整窗参数位级一致、系统按覆盖度与风险阈值决定早预警/终结算发布并输出对账结果、回滚后旧窗口分段冻结失效，以及千条读数的耗时/峰值内存预算。

## HTTP 服务启动

```bash
PYTHONPATH=src python3 -m cone_crush_align.cli serve --host 0.0.0.0 --port 8000
```

容器部署：

```bash
docker compose up -d --build
```
