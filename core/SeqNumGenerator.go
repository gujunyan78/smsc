package core

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

var Seq *SeqNumGenerator

// SeqNumGenerator 序列号生成器
type SeqNumGenerator struct {
	current uint32
	file    string        // 持久化文件路径
	mu      sync.Mutex    // 用于文件操作的互斥锁
	closeCh chan struct{} // 关闭信号
}

// seqState 持久化状态结构
type seqState struct {
	Current uint32 `json:"current"`
}

// NewSeqNumGenerator 创建新的序列号生成器
// file 持久化文件路径，为空则不持久化
// start 起始序列号(默认为1，避免使用0)
func NewSeqNumGenerator(file string, start ...uint32) (*SeqNumGenerator, error) {
	initSeq := uint32(1)
	if len(start) > 0 && start[0] != 0 {
		initSeq = start[0]
	}

	g := &SeqNumGenerator{
		current: initSeq - 1,
		file:    file,
		closeCh: make(chan struct{}),
	}

	// 如果指定了持久化文件，尝试加载状态
	if file != "" {
		if err := g.load(); err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		// 启动定时保存（每5秒），防止异常退出丢失太多进度
		go g.startPeriodicSave(5 * time.Second)
	}
	Seq = g
	return g, nil
}

// Next 获取下一个序列号(线程安全)
func (g *SeqNumGenerator) Next() uint32 {
	for {
		current := atomic.LoadUint32(&g.current)
		next := current + 1

		// 处理循环(跳过0，超过0xFFFFFFFF后从1开始)
		if next == 0 {
			next = 1
		}

		// 使用CAS确保原子性
		if atomic.CompareAndSwapUint32(&g.current, current, next) {
			return next
		}
		// 如果CAS失败，重试
	}
}

// Current 获取当前序列号(不递增)
func (g *SeqNumGenerator) Current() uint32 {
	return atomic.LoadUint32(&g.current)
}

// Reset 重置序列号
func (g *SeqNumGenerator) Reset(start uint32) {
	if start == 0 {
		start = 1
	}
	atomic.StoreUint32(&g.current, start-1)
	if g.file != "" {
		go g.save()
	}
}

// Close 关闭生成器并保存状态
func (g *SeqNumGenerator) Close() error {
	if g.file == "" {
		return nil
	}
	close(g.closeCh)
	return g.save()
}

// startPeriodicSave 定时保存状态到文件
func (g *SeqNumGenerator) startPeriodicSave(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-g.closeCh:
			return
		case <-ticker.C:
			if err := g.save(); err != nil {
				log.Printf("[SEQ] periodic save failed: %v", err)
			}
		}
	}
}

// load 从文件加载状态，并用当前时间戳作为下界防止重启重复
func (g *SeqNumGenerator) load() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	var fileCurrent uint32
	data, err := os.ReadFile(g.file)
	if err != nil {
		return err
	}

	var state seqState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}

	// 确保加载的值有效（跳过0）
	if state.Current != 0 {
		fileCurrent = state.Current
	}

	// 用当前Unix时间戳作为下界，防止重启后序列号回退重复
	timeFloor := uint32(time.Now().Unix())
	if fileCurrent < timeFloor {
		fileCurrent = timeFloor
	}

	atomic.StoreUint32(&g.current, fileCurrent)
	return nil
}

// save 保存状态到文件
func (g *SeqNumGenerator) save() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	state := seqState{
		Current: atomic.LoadUint32(&g.current),
	}

	data, err := json.Marshal(state)
	if err != nil {
		return err
	}

	// 原子写入：先写临时文件，然后重命名
	tmpFile := g.file + ".tmp"
	if err := os.WriteFile(tmpFile, data, 0644); err != nil {
		return err
	}

	return os.Rename(tmpFile, g.file)
}

func MessageID(prefix string) string {
	// 时间戳(ns) + 随机数
	id := fmt.Sprintf("%s%d%06x", prefix, time.Now().UnixNano(), rand.Int31()&0xFFFFFF)

	// 限制长度
	if len(id) > 64 {
		id = id[:64]
	}
	return id
}
