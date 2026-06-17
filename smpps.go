package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"smsc/bean"
	"smsc/core"
	"time"
)

func main() {

	data, err := os.ReadFile("smsc.json")
	if err != nil {
		log.Panic(err)
	}
	config := core.Config{}
	err = json.Unmarshal(data, &config)
	if err != nil {
		log.Panic(err)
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

	// 初始化异步数据库写入器（批量大小100，刷新间隔50ms）
	core.GlobalAsyncDBWriter = core.NewAsyncDBWriter(100, 50*time.Millisecond)
	defer core.GlobalAsyncDBWriter.Close()

	// 使用 DLR Worker Pool 替代单线程处理（50个worker，缓冲10000）
	core.DevliverManager = core.NewDLRWorkerPool(50, 10000)
	defer core.DevliverManager.Close()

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

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt)
	<-quit
	svr.Close()
	log.Print("closing smsc")
}
