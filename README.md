# DHCP 冲突隔离演练台

本地演练页面：装机领到 IPv4 后，如果值班员发现地址已被静态设备占用，就报冲突——
系统撤下**现行租约**并把地址隔离；两次 ARP 探测都正常结束且未见占用后，地址才放回池中。

## 运行

```bash
docker compose up --build
```

打开 <http://localhost:8000>。池状态保存在 Compose 卷 `drill-data`（SQLite），
`docker compose down` 保留数据，`down -v` 清空。

不用 Docker 时：

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/uvicorn app.main:app --port 8000
```

环境变量：`DRILL_DB`（数据库路径，默认 `data/drill.sqlite3`）、
`DRILL_POOL`（逗号分隔的地址池，默认 `192.168.77.10`–`192.168.77.19`）。

## 规则

- **领租约**：自动分配池中最小可用地址，也可指定地址；已租出/隔离中的地址不能发。
- **报冲突**：必须同时提供该地址的**现行生效租约 ID**。旧租约、别的地址的租约、
  没有生效租约的回报都会被拒绝（409），不会改动状态。
- **隔离复查**：只对隔离中的地址发起。两次探测中只要有一次「发现占用 / 未收到回包 /
  异常结束 / 尚未完成」，隔离就继续有效。
- **取消 / 取消并重开**：取消后隔离仍有效；重开会立即作废旧复查并开新的。
  旧复查的探测结果按「运行 ID + 当前活动复查」双重校验，晚到时被丢弃，
  **不可能**解除隔离或把地址放回池。
- **并发**：探测在后台线程模拟延迟回包，等待期间池中其他地址照常发放。
- **重启**：复查进度落 SQLite。服务重启时未完成的复查标记为「重启中断」，
  地址仍隔离，需人工重新发起复查；已完成的隔离与租约记录原样保留。

## 页面

- 可设置两次样例 ARP 探测的结果（正常结束/发现占用/未收到回包/异常结束）和延迟毫秒数。
- 地址池、隔离区、租约历史按秒刷新。

## 测试

```bash
.venv/bin/python -m pytest tests -q
```

覆盖：发放/占满、现行租约报冲突、旧租约拒绝、两次探测回池、单次异常保持隔离、
取消后迟到回包、取消并重开、重启中断与重做、等待回包不阻塞其他发放。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 池、地址、复查、租约全量快照 |
| POST | `/api/leases` | `{device_name, device_mac?, ip?}` |
| POST | `/api/conflicts` | `{ip, lease_id, note?}` |
| POST | `/api/rechecks` | `{ip, outcome, second_outcome?, delay_ms}` |
| POST | `/api/rechecks/{id}/cancel` | 取消，隔离保留 |
| POST | `/api/rechecks/{id}/restart` | `{outcome, second_outcome?, delay_ms}` 取消并重开 |
