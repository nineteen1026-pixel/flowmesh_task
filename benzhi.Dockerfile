# benzhi.Dockerfile —— 保留完整 Go 工具链的验证镜像（禁止多阶段只留二进制）
FROM golang:1.22

# 工具链固定为镜像自带的 1.22，不允许自动下载更高版本
ENV GOTOOLCHAIN=local
ENV CGO_ENABLED=1

WORKDIR /src
COPY . /src

# 依赖在构建阶段预取，确保容器启动后可以离线编译和测试。
RUN go mod download && go build ./...

CMD ["bash"]
