package logic

import (
	"log"
	"smsc/bean"
)

const (
	Rx              = int64(1)
	Tx              = int64(0)
	Trx             = int64(2)
	ESME_RBINDFAIL  = 0x0000000D //BIND失败
	ESME_RINVPASWD  = 0x0000000E //无效密码
	ESME_RINVSYSID  = 0x0000000F //无效系统ID
	ESME_RINVBNDSTS = 0x00000004 //不正确的BIND状态
)

func CheckSmeSystemid(systemid string, password string, bindtype int64) uint32 {
	// 0 Tx(Transmitter) 1 Rx(Receiver) 2 Trx(Transceiver)
	//TODO
	obj, err := bean.GetSmsc_smeBySystemid(systemid)
	if err != nil {
		log.Println("用户不存在，或账户不可用")
		return ESME_RINVSYSID
	}

	if obj.Bind_pwd != password {
		log.Println("密码不正确")
		return ESME_RINVPASWD
	}

	if obj.Bind_type != bindtype {
		log.Println("绑定类型不正确")
		return ESME_RINVBNDSTS
	}
	return uint32(0)
}
