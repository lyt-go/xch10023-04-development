# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 调度时段（窗口）额度约束

调度时段的消费额度会真正约束租约领取，而不只是登记：

1. `POST /api/dispatch/windows` 登记窗口：`窗口编号`、`目标队列`、`窗口起点`、`窗口终点`（时间戳秒）、`消费额度`。
2. `POST /api/dispatch/windows/pass` 申请**窗口放行凭证**。窗口须处于起止区间内，且凭证目标队列与窗口登记队列一致，否则返回 HTTP 409。
3. `POST /api/dispatch/claim` 携带 `窗口凭证` 才可为带目标队列的投递发放租约；领取时再次校验窗口条件与额度。只有目标队列、窗口起止都一致的领取才占用该窗口额度，其他队列的空余额度不能挪借。
4. `POST /api/dispatch/jobs/{id}/ack` 完成回执时，额度在 `done` 0→1 的唯一一次结算中归还窗口；回执重试幂等，不会二次退款。回执可带 `窗口编号`，与租约实际占额时段不一致时返回 409。
5. `GET /api/dispatch/windows` 查看每个窗口的 `消费额度`、`占额中`、`已结算` 与状态；`GET /api/dispatch/windows/pass` 查看凭证的签发、使用与留痕，值班人可据此追到同一业务编号在哪个窗口、用谁的额度办理。

无目标队列的历史投递保留原无凭证领取路径。示例（窗口须覆盖当前时间）：

```sh
curl -X POST http://127.0.0.1:8000/api/dispatch/windows -H 'Content-Type: application/json' \
  -d '{"窗口编号":"A","目标队列":"Q1","窗口起点":1764500000,"窗口终点":1764503600,"消费额度":1}'
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' \
  -d '{"reference":"W-4","message":"排期任务","目标队列":"Q1"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/windows/pass -H 'Content-Type: application/json' \
  -d '{"窗口编号":"A","目标队列":"Q1"}'
# 用上一步返回的「窗口凭证」领取
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' \
  -d '{"worker":"node-01","窗口凭证":"<凭证>"}'
```
