package core

import (
	"context"
	"database/sql"
	"sync"
	"time"
)

var LongSMSservice *LongSMSService

type LongSMSService struct {
	db         *sql.DB
	reassembly map[int]map[string][]*SMSFragment // sarMsgRefNum -> destinationAddr -> fragments
	mutex      sync.Mutex
	closeCh    chan struct{}
}

type SMSFragment struct {
	ID        int64
	Content   string
	SeqNum    int
	Total     int
	CreatedAt time.Time
}

func NewLongSMSService(db *sql.DB) *LongSMSService {
	service := &LongSMSService{
		db:         db,
		reassembly: make(map[int]map[string][]*SMSFragment),
		closeCh:    make(chan struct{}),
	}
	go service.cleanupRoutine()
	return service
}

// 处理新的短信片段
func (s *LongSMSService) ProcessFragment(fragment *SubmitSMPDU) (string, bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	refNum := fragment.SarMsgRefNum
	destAddr := fragment.DestinationAddr

	// 初始化存储结构
	if s.reassembly[refNum] == nil {
		s.reassembly[refNum] = make(map[string][]*SMSFragment)
	}
	if s.reassembly[refNum][destAddr] == nil {
		s.reassembly[refNum][destAddr] = make([]*SMSFragment, fragment.SarTotalSegments)
	}

	// 存储片段
	seq := fragment.SarSegmentSeqnum - 1 // 序号从1开始，索引从0开始
	if seq >= 0 && seq < len(s.reassembly[refNum][destAddr]) {
		s.reassembly[refNum][destAddr][seq] = &SMSFragment{
			Content:   string(fragment.ShortMessage),
			SeqNum:    fragment.SarSegmentSeqnum,
			Total:     fragment.SarTotalSegments,
			CreatedAt: time.Now(),
		}
	}

	// 检查是否完整
	return s.checkComplete(refNum, destAddr)
}

// 检查是否已收到所有片段
func (s *LongSMSService) checkComplete(refNum int, destAddr string) (string, bool) {
	fragments := s.reassembly[refNum][destAddr]

	// 检查是否所有片段都已到达
	for _, frag := range fragments {
		if frag == nil {
			return "", false
		}

		// 检查是否过期（5分钟）
		if time.Since(frag.CreatedAt) > 5*time.Minute {
			delete(s.reassembly[refNum], destAddr)
			return "", false
		}
	}

	// 重组完整短信
	var fullMessage string
	for _, frag := range fragments {
		fullMessage += frag.Content
	}

	// 清除缓存
	delete(s.reassembly[refNum], destAddr)
	if len(s.reassembly[refNum]) == 0 {
		delete(s.reassembly, refNum)
	}

	return fullMessage, true
}

// 定期清理过期片段
func (s *LongSMSService) cleanupRoutine() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-s.closeCh:
			return
		case <-ticker.C:
			s.mutex.Lock()
			now := time.Now()

			for refNum, destMap := range s.reassembly {
				for destAddr, fragments := range destMap {
					for _, frag := range fragments {
						if frag != nil && now.Sub(frag.CreatedAt) > 5*time.Minute {
							delete(destMap, destAddr)
							break
						}
					}
				}

				if len(destMap) == 0 {
					delete(s.reassembly, refNum)
				}
			}

			s.mutex.Unlock()
		}
	}
}

// 保存完整的长短信到数据库
func (s *LongSMSService) SaveCompleteMessage(refNum int, destAddr, fullMessage string) error {
	_, err := s.db.ExecContext(
		context.Background(),
		`INSERT INTO smsc_long_sms 
			(ref_num, destination_addr, full_message, created_at) 
		 VALUES (?, ?, ?, ?)`,
		refNum, destAddr, fullMessage, time.Now(),
	)
	return err
}
