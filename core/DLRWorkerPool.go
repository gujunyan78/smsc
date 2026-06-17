package core

import (
	"log"
	"sync"
	"time"
)

// DLRWorkerPool DLR 并行处理工作池
type DLRWorkerPool struct {
	tasks       chan DeliveryTask
	workerCount int
	wg          sync.WaitGroup
}

// NewDLRWorkerPool 创建 DLR 工作池
func NewDLRWorkerPool(workerCount int, bufferSize int) *DLRWorkerPool {
	pool := &DLRWorkerPool{
		tasks:       make(chan DeliveryTask, bufferSize),
		workerCount: workerCount,
	}

	// 启动 worker goroutines
	for i := 0; i < workerCount; i++ {
		pool.wg.Add(1)
		go pool.worker(i)
	}

	return pool
}

// PutDevliverTask 提交 DLR 任务（兼容原有接口）
func (p *DLRWorkerPool) PutDevliverTask(systemid string, pdu DeliverSMPDU) {
	task := DeliveryTask{
		Deliver:  pdu,
		Systemid: systemid,
		ExecTime: time.Now().Add(10 * time.Second),
	}

	select {
	case p.tasks <- task:
		// 静默提交，不输出日志
	default:
		log.Printf("[ERROR] DLR queue full, dropping task for SystemID: %s", systemid)
	}
}

// Submit 提交 DLR 任务（新接口）
func (p *DLRWorkerPool) Submit(task DeliveryTask) {
	select {
	case p.tasks <- task:
	default:
		log.Printf("[ERROR] DLR task queue full, dropping task for SystemID: %s", task.Systemid)
	}
}

// worker 工作 goroutine
func (p *DLRWorkerPool) worker(id int) {
	defer p.wg.Done()

	for task := range p.tasks {
		// 等待到指定执行时间
		waitDuration := time.Until(task.ExecTime)
		if waitDuration > 0 {
			time.Sleep(waitDuration)
		}

		// 查找会话
		sessions := Manager.GetSessionsBySystemID(task.Systemid)
		if len(sessions) == 0 {
			log.Printf("[ERROR] DLR: no session for SystemID: %s", task.Systemid)
			continue
		}

		// 选择第一个可用会话发送
		selectedSession := sessions[0]

		// 检查会话的接收权限 (Receiver=1 或 Transceiver=2)
		if selectedSession.BindType != 1 && selectedSession.BindType != 2 {
			log.Printf("[WARN] DLR: session %s has no receive permission (BindType=%d)",
				selectedSession.ID, selectedSession.BindType)
		}

		// 发送 DLR
		err := WritePDU(selectedSession.Conn, &task.Deliver)
		if err != nil {
			log.Printf("[ERROR] DLR send failed to %s: %v", task.Systemid, err)
		}
	}
}

// Start 启动处理（兼容原有接口，实际在 NewDLRWorkerPool 时已启动）
func (p *DLRWorkerPool) Start() {
}

// Close 关闭工作池
func (p *DLRWorkerPool) Close() {
	close(p.tasks)
	p.wg.Wait()
}
