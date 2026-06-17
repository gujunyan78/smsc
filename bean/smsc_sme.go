package bean

import (
	"database/sql"
	"errors"
)

type Smsc_sme_Bean struct {
	Id        int64  `json:"id"`
	System_id string `json:"system_id"`
	Bind_pwd  string `json:"bind_pwd"`
	Bind_type int64  `json:"bind_type"`
	Ipaddress string `json:"ipaddress"`
	State     int64  `json:"state"`
}

func GetSmsc_smeBySystemid(systemid string) (*Smsc_sme_Bean, error) {
	bean := Smsc_sme_Bean{}
	err := DB.Ping()
	if err != nil {
		return &bean, err
	}
	sql := "select id,system_id,bind_pwd,bind_type,ipaddress,state from smsc_sme where system_id=? and state =1"
	rows, err := DB.Query(sql, systemid)
	if err != nil {
		return &bean, err
	}
	defer rows.Close()
	for rows.Next() {
		err = rows.Scan(&bean.Id, &bean.System_id, &bean.Bind_pwd, &bean.Bind_type, &bean.Ipaddress, &bean.State)
		return &bean, err
	}
	return &bean, errors.New("no data")
}

func GetSmsc_sme(obj Smsc_sme_Bean) (*Smsc_sme_Bean, error) {
	bean := Smsc_sme_Bean{}
	err := DB.Ping()
	if err != nil {
		return &bean, err
	}
	sql := "select id,system_id,bind_pwd,bind_type,ipaddress,state from smsc_sme where id=?"
	rows, err := DB.Query(sql, obj.Id)
	if err != nil {
		return &bean, err
	}
	defer rows.Close()
	for rows.Next() {
		err = rows.Scan(&bean.Id, &bean.System_id, &bean.Bind_pwd, &bean.Bind_type, &bean.Ipaddress, &bean.State)
		return &bean, err
	}
	return &bean, errors.New("no data")
}

func (m *Smsc_sme_Bean) Add() (sql.Result, error) {
	err := DB.Ping()
	if err != nil {
		return nil, err
	}
	sql := "insert into smsc_sme(id,system_id,bind_pwd,bind_type,ipaddress,state)value(?,?,?,?,?,?)"
	result, err := DB.Exec(sql, m.Id, m.System_id, m.Bind_pwd, m.Bind_type, m.Ipaddress, m.State)
	return result, err
}

func (m *Smsc_sme_Bean) Update() (sql.Result, error) {
	err := DB.Ping()
	if err != nil {
		return nil, err
	}
	sql := "update smsc_sme set System_id=?,Bind_pwd=?,Bind_type=?,Ipaddress=?,State=? where id=?"
	result, err := DB.Exec(sql, m.System_id, m.Bind_pwd, m.Bind_type, m.Ipaddress, m.State, m.Id)
	return result, err
}

func (m *Smsc_sme_Bean) Delete() error {
	err := DB.Ping()
	if err != nil {
		return err
	}
	sql := "delete from  smsc_sme where id=?"
	_, err = DB.Exec(sql, m.Id)
	return err
}

func GetSmsc_smeList(where string) ([]*Smsc_sme_Bean, error) {
	list := make([]*Smsc_sme_Bean, 0)
	err := DB.Ping()
	if err != nil {
		return list, err
	}
	sql := ""
	if where == "" {
		sql = "select id,system_id,bind_pwd,bind_type,ipaddress,state from smsc_sme"
	} else {
		sql = "select id,system_id,bind_pwd,bind_type,ipaddress,state from smsc_sme where " + where
	}
	if where == "" {
		rows, err := DB.Query(sql)
		if err != nil {
			return list, err
		}
		defer rows.Close()
		for rows.Next() {
			bean := Smsc_sme_Bean{}
			err = rows.Scan(&bean.Id, &bean.System_id, &bean.Bind_pwd, &bean.Bind_type, &bean.Ipaddress, &bean.State)
			if err == nil {
				list = append(list, &bean)
			}
		}
		return list, nil
	} else {
		rows, err := DB.Query(sql, where)
		if err != nil {
			return list, err
		}
		defer rows.Close()
		for rows.Next() {
			bean := Smsc_sme_Bean{}
			err = rows.Scan(&bean.Id, &bean.System_id, &bean.Bind_pwd, &bean.Bind_type, &bean.Ipaddress, &bean.State)
			if err == nil {
				list = append(list, &bean)
			}
		}
		return list, nil
	}
}
