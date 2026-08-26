# BENZHI_README · flowmesh

## 项目简介

`flowmesh` 是一个工作流编排引擎库，纯标准库实现，无外部依赖。把工作流定义成 DAG，
做环检测、拓扑分层、并发调度、条件跳过、失败重试退避、状态机流转、事件广播、
运行快照持久化，并通过 HTTP API + 内嵌静态页面暴露运行态。

- module：`flowmesh`
- go.mod：`go 1.22`（无 toolchain 指令）
- 工具链：`GOTOOLCHAIN=local`，容器内固定使用 golang:1.22 自带的 1.22
- 规模：23 个 internal 包，7000+ 行非测试代码，纯标准库

## 目录

```
cmd/flowmesh/    可执行入口（-once 只跑一遍工作流；否则跑完后监听 HTTP）
internal/        引擎各子系统，每个包自带单元测试
web/             内嵌的只读运维页面（原生 JS，无框架无 CDN）
```

## 标准构建 / 运行 / 测试命令

本机：

```bash
export GOTOOLCHAIN=local
go build ./...
go test ./...
go run ./cmd/flowmesh -once           # 跑一遍示例工作流并打印结果
go run ./cmd/flowmesh                 # 跑完后监听 127.0.0.1:8080，浏览器打开看运维页面
```

容器（双架构，每架构独立 tag）：

```bash
chmod +x build_benzhi_docker.sh
./build_benzhi_docker.sh benzhi-flowmesh linux/arm64
./build_benzhi_docker.sh benzhi-flowmesh linux/amd64

# 注意用 bash -c，不要用 bash -lc（登录 shell 会重置 PATH 导致找不到 go）
# --pull=never：本地没有就报错，绝不去拉远端
docker run --rm --pull=never --platform linux/arm64 benzhi-flowmesh:arm64 \
  bash -c "go build ./... && go test ./... && echo CONTAINER_OK"
docker run --rm --pull=never --platform linux/amd64 benzhi-flowmesh:amd64 \
  bash -c "go build ./... && go test ./... && echo CONTAINER_OK"
```

两个 `CONTAINER_OK` 都出现即为交付物可用。
