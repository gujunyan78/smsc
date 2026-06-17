package core

import (
	"encoding/json"
	"fmt"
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
	file    string     // 持久化文件路径
	mu      sync.Mutex // 用于文件操作的互斥锁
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
	}

	// 如果指定了持久化文件，尝试加载状态
	if file != "" {
		if err := g.load(); err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	Seq = g
	return g, nil
}

// Next 获取下一个序列号(线程安全)
func (g *SeqNumGenerator) Next() uint32 {
	for {
		current := atomic.LoadUint32(&g.current)
		next := current + 1

		// 处理循环(跳过0，超过0x7FFFFFFF后从1开始)
		if next == 0 || next > 0x7FFFFFFF {
			next = 1
		}

		// 使用CAS确保原子性
		if atomic.CompareAndSwapUint32(&g.current, current, next) {
			// 持久化状态
			if g.file != "" {
				go g.save() // 异步保存，不阻塞主流程
			}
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
	return g.save()
}

// load 从文件加载状态
func (g *SeqNumGenerator) load() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	data, err := os.ReadFile(g.file)
	if err != nil {
		return err
	}

	var state seqState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}

	// 确保加载的值有效
	if state.Current == 0 || state.Current > 0x7FFFFFFF {
		state.Current = 0 // 下次Next()会返回1
	}

	atomic.StoreUint32(&g.current, state.Current)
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
