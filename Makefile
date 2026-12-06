# GuideFlow — 单连接多请求复用协议仿真台
# 所有目标均只使用 Go 标准库；需要 Go 1.22+。

GO ?= go
SELFCHECK_SEED ?= 20261204
SELFCHECK_N ?= 300
DEMO_ADDR ?= 127.0.0.1:31277
TCP_ADDR ?= 127.0.0.1:32109

.PHONY: all fmt vet build test selfcheck demo tcp-server tcp-client clean

all: build

fmt:
	$(GO) fmt ./...
	gofmt -w cmd internal

vet:
	$(GO) vet ./...

build:
	$(GO) build ./...

test:
	$(GO) test ./... -count=1 -timeout 600s

# 固定种子数百台讲解器全量自测 + 7 个隔离特性用例；全绿时退出码 0。
selfcheck:
	$(GO) run ./cmd/selfcheck -n $(SELFCHECK_N) -seed $(SELFCHECK_SEED) -timeout 12m

# 网页控制台 + 持续运行的仿真舰队（默认 200 台，可用 -devices 调整）。
demo:
	$(GO) run ./cmd/demo -devices 120 -seed $(SELFCHECK_SEED) -addr $(DEMO_ADDR)

demo-stress:
	$(GO) run ./cmd/demo -devices 60 -seed $(SELFCHECK_SEED) -stress -addr $(DEMO_ADDR)

# 真实 TCP 上的独立服务端 / 客户端（自定义二进制帧，单连接多路复用）。
tcp-server:
	$(GO) run ./cmd/guide-server -addr $(TCP_ADDR) -seed $(SELFCHECK_SEED)

tcp-client:
	$(GO) run ./cmd/guide-client -addr $(TCP_ADDR) -seed $(SELFCHECK_SEED) \
		-lang zh -spot spot-01 -out ./guide-out -chaos=true -timeout 60s

tcp-switch:
	$(GO) run ./cmd/guide-client -addr $(TCP_ADDR) -seed $(SELFCHECK_SEED) \
		-lang zh -spot spot-04 -out ./guide-out-sw -chaos=false -switch en \
		-margin 8192 -drain-bps 4096 -timeout 90s

clean:
	rm -rf ./guide-out ./guide-out-sw
