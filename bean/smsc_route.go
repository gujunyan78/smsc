package bean

import (
	"database/sql"
	"errors"
)

type Smsc_route_Bean struct {
	Id        int64  `json:"id"`
	Pfx       string `json:"pfx"`
	Address   string `json:"address"`
	Tls       int64  `json:"tls"`
	Systemid  string `json:"systemid"`
	Login_pwd string `json:"login_pwd"`
	Bind_type int64  `json:"bind_type"`
	State     int64  `json:"state"`
}

func GetSmsc_route(obj Smsc_route_Bean) (*Smsc_route_Bean, error) {
	bean := Smsc_route_Bean{}
	err := DB.Ping()
	if err != nil {
		return &bean, err
	}
	sql := "select id,pfx,address,tls,systemid,login_pwd,bind_type,state from smsc_route where id=?"
	rows, err := DB.Query(sql, obj.Id)
	if err != nil {
		return &bean, err
	}
	defer rows.Close()
	for rows.Next() {
		err = rows.Scan(&bean.Id, &bean.Pfx, &bean.Address, &bean.Tls, &bean.Systemid, &bean.Login_pwd, &bean.Bind_type, &bean.State)
		return &bean, err
	}
	return &bean, errors.New("no data")
}

func (m *Smsc_route_Bean) Add() (sql.Result, error) {
	err := DB.Ping()
	if err != nil {
		return nil, err
	}
	sql := "insert into smsc_route(id,pfx,address,tls,systemid,login_pwd,bind_type,state)value(?,?,?,?,?,?,?,?)"
	result, err := DB.Exec(sql, m.Id, m.Pfx, m.Address, m.Tls, m.Systemid, m.Login_pwd, m.Bind_type, m.State)
	return result, err
}

func (m *Smsc_route_Bean) Update() (sql.Result, error) {
	err := DB.Ping()
	if err != nil {
		return nil, err
	}
	sql := "update smsc_route set Pfx=?,Address=?,Tls=?,Systemid=?,Login_pwd=?,Bind_type=?,State=? where id=?"
	result, err := DB.Exec(sql, m.Pfx, m.Address, m.Tls, m.Systemid, m.Login_pwd, m.Bind_type, m.State, m.Id)
	return result, err
}

func (m *Smsc_route_Bean) Delete() error {
	err := DB.Ping()
	if err != nil {
		return err
	}
	sql := "delete from  smsc_route where id=?"
	_, err = DB.Exec(sql, m.Id)
	return err
}

func GetSmsc_routeList(where string) ([]*Smsc_route_Bean, error) {
	list := make([]*Smsc_route_Bean, 0)
	err := DB.Ping()
	if err != nil {
		return list, err
	}
	sql := ""
	if where == "" {
		sql = "select id,pfx,address,tls,systemid,login_pwd,bind_type,state from smsc_route"
	} else {
		sql = "select id,pfx,address,tls,systemid,login_pwd,bind_type,state from smsc_route where " + where
	}
	if where == "" {
		rows, err := DB.Query(sql)
		if err != nil {
			return list, err
		}
		defer rows.Close()
		for rows.Next() {
			bean := Smsc_route_Bean{}
			err = rows.Scan(&bean.Id, &bean.Pfx, &bean.Address, &bean.Tls, &bean.Systemid, &bean.Login_pwd, &bean.Bind_type, &bean.State)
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
			bean := Smsc_route_Bean{}
			err = rows.Scan(&bean.Id, &bean.Pfx, &bean.Address, &bean.Tls, &bean.Systemid, &bean.Login_pwd, &bean.Bind_type, &bean.State)
			if err == nil {
				list = append(list, &bean)
			}
		}
		return list, nil
	}
}
