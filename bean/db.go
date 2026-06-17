package bean

import (
	"database/sql"
	"encoding/binary"
	_ "github.com/go-sql-driver/mysql"
	"math"
)

var DB *sql.DB
var StrConn string

func InitDatabase(connstr string) error {
	var err error
	StrConn = connstr
	DB, err = sql.Open("mysql", connstr)
	if err != nil {
		return err
	}

	// 优化连接池配置以提升并发性能
	DB.SetMaxOpenConns(100)              // 最大打开连接数（从 10 提升到 100）
	DB.SetMaxIdleConns(50)               // 最大空闲连接数（从 10 提升到 50）
	DB.SetConnMaxLifetime(3600000000000) // 连接最大生命周期 1 小时
	DB.SetConnMaxIdleTime(600000000000)  // 空闲连接最大时间 10 分钟

	return nil
}

func Float32frombytes(bytes []byte) float32 {
	bits := binary.LittleEndian.Uint32(bytes)
	float := math.Float32frombits(bits)
	return float
}

func Float32bytes(float float32) []byte {
	bits := math.Float32bits(float)
	bytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(bytes, bits)
	return bytes
}
