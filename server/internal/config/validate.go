package config

import (
	"fmt"
	"net"
)

func validateTLS(address, cert, key string) error {
	host, _, _ := net.SplitHostPort(address) // already parsed by parseListenAddr
	if (cert == "") != (key == "") || cert == "" && !net.ParseIP(host).IsLoopback() {
		return fmt.Errorf("%s and %s must be supplied together and are required outside literal loopback", tlsCert.name, tlsKey.name)
	}
	return nil
}
