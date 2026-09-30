package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"smsc/bean"
	"smsc/core"
	"time"
)

func main() {
	dashboardPort := flag.Int("port", 8080, "HTTP dashboard port (default 8080)")
	flag.Parse()

	data, err := os.ReadFile("smsc.json")
	if err != nil {
		log.Panic(err)
	}
	config := core.Config{}
	err = json.Unmarshal(data, &config)
	if err != nil {
		log.Panic(err)
	}

	// 设置默认值：route_enabled 和 mock_enabled 未配置时默认为 true（保持原有行为）
	if !config.RouteEnabled && !config.MockEnabled {
		// JSON中两个字段都未设置时（Go bool零值），默认全部启用
		// 注意：无法区分"未设置"与"显式设为false"，需要时可在JSON中显式设置
		config.RouteEnabled = true
		config.MockEnabled = true
		log.Println("[CONFIG] route_enabled and mock_enabled defaulting to true")
	}

	_, err = core.NewSeqNumGenerator("seq_state.json")
	if err != nil {
		log.Fatalf("Failed to create generator: %v", err)
	}
	defer core.Seq.Close() // 确保退出时保存状态
	core.Seq.Reset(0x7FFFFFF0)

	// 先初始化数据库
	err = bean.InitDatabase(config.SqlConn)
	if err != nil {
		log.Panic(err)
	}

	core.LongSMSservice = core.NewLongSMSService(bean.DB)
	core.Manager = core.NewSessionManager()

	// 加载路由(route.txt)清单，并启动热重载(每10s轮询)
	core.GlobalRouteChecker = core.NewRouteChecker("route.txt")
	core.GlobalRouteChecker.StartReload(10 * time.Second)

	// mock_enabled=true:  无需mocklist（全部模拟）
	// mock_enabled=false: 加载mocklist.txt用于区分模拟/外发
	if !config.MockEnabled {
		core.GlobalMockList = core.NewMockList("mocklist.txt")
		core.GlobalMockList.StartReload(10 * time.Second)
	}

	// 初始化上游通道（连接外部SMSC）
	if config.UpChannel != nil && config.UpChannel.ServerIP != "" {
		core.GlobalUpChannel = core.NewUpChannel(*config.UpChannel, config.SystemID)
		go core.GlobalUpChannel.Start()
		log.Printf("UpChannel initialized: %s -> %s", config.SystemID, config.UpChannel.ServerIP)
	} else {
		log.Println("UpChannel not configured, external SMS forwarding disabled")
	}

	// 初始化异步数据库写入器（buffer大小、批量大小、刷新间隔可配）
	dbBufferSize := config.DbBufferSize
	if dbBufferSize <= 0 {
		dbBufferSize = 10000
	}
	dbBatchSize := config.DbBatchSize
	if dbBatchSize <= 0 {
		dbBatchSize = 100
	}
	core.GlobalAsyncDBWriter = core.NewAsyncDBWriter(dbBufferSize, dbBatchSize, 50*time.Millisecond)
	defer core.GlobalAsyncDBWriter.Close()

	// 使用 DLR Worker Pool 替代单线程处理（15000个worker，缓冲50000，支持400+DLR/秒，30秒延迟）
	// worker数 = 目标TPS(400) × 延迟(30s) = 12000，留25%余量取15000
	core.DevliverManager = core.NewDLRWorkerPool(15000, 50000)
	defer core.DevliverManager.Close()

	// 启动送达回执统计（每10秒输出）
	core.GlobalDLRStats.StartReport()

	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		for range ticker.C {
			cleaned := core.Manager.CleanupInactiveSessions(120 * time.Second)
			if cleaned > 0 {
				fmt.Printf("Cleaned %d inactive sessions\n", cleaned)
			}
		}
	}()

	svr, _ := core.NewTcpServer(config)
	svr.Start()

	// 启动 HTTP 仪表盘（仅内网访问）
	core.StartDashboard(core.DashboardConfig{
		Addr:     fmt.Sprintf("127.0.0.1:%d", *dashboardPort),
		SystemID: config.SystemID,
		Config:   config,
	})

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt)
	<-quit
	svr.Close()
	log.Print("closing smsc")
}
