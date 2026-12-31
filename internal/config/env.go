package config

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
)

// LoadEnv reads the environment configuration from the process environment.
// Loading a .env file into the environment is the caller's job (cmd/*).
func LoadEnv() (*Env, error) {
	var errs []error

	required := func(key string) string {
		v := os.Getenv(key)
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is required", key))
		}
		return v
	}

	env := &Env{
		RabbitMQHost:     required("RABBITMQ_HOST"),
		RabbitMQUser:     required("RABBITMQ_USER"),
		RabbitMQPassword: required("RABBITMQ_PASSWORD"),
		RedisAddr:        required("REDIS_ADDR"),
		RedisPassword:    os.Getenv("REDIS_PASSWORD"),
		ServerIPAddress:  os.Getenv("SERVER_IP_ADDRESS"),
	}

	if raw := required("RABBITMQ_PORT"); raw != "" {
		port, err := strconv.Atoi(raw)
		if err != nil || port < 1 || port > 65535 {
			errs = append(errs, fmt.Errorf("RABBITMQ_PORT %q is not a valid port", raw))
		} else {
			env.RabbitMQPort = port
		}
	}

	// go-redis dials a value that starts with "/" as a Unix socket. The value is
	// left out of the message, since a redis:// URL would put its password in
	// the log.
	if addr := env.RedisAddr; addr != "" && !strings.HasPrefix(addr, "/") && !isHostPort(addr) {
		errs = append(errs, errors.New("REDIS_ADDR is not a host:port address with a port from 1 to 65535"))
	}

	if ip := env.ServerIPAddress; ip != "" {
		addr, err := netip.ParseAddr(ip)
		if err != nil || !addr.Is4() {
			errs = append(errs, fmt.Errorf("SERVER_IP_ADDRESS %q is not an IPv4 address", ip))
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return env, nil
}

// isHostPort reports whether addr is a host and a port number. An empty host
// stands for the local machine.
func isHostPort(addr string) bool {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0
}
