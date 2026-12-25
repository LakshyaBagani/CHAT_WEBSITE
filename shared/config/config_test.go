package config_test

import (
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

type settings struct {
	config.Common
	Brokers  []string       `env:"KAFKA_BROKERS"`
	TTL      time.Duration  `env:"ACCESS_TOKEN_TTL" default:"10m"`
	Max      int            `env:"CONN_MAX" default:"20000"`
	Small    int8           `env:"SMALL" default:"1"`
	Ratio    float64        `env:"RATIO" default:"0.5"`
	Secure   bool           `env:"COOKIE_SECURE" default:"true"`
	Password logging.Secret `env:"REDIS_PASSWORD"`
}

func env(changes map[string]string) func(string) (string, bool) {
	all := map[string]string{
		"APP_ENV": "dev", "SERVICE_NAME": "user", "INSTANCE_ID": "user-1",
		"KAFKA_BROKERS": "a:1, b:2", "REDIS_PASSWORD": "pw",
	}
	for k, v := range changes {
		all[k] = v
	}
	return func(name string) (string, bool) { v, ok := all[name]; return v, ok }
}

func TestLoad(t *testing.T) {
	var got settings
	err := config.LoadFrom(env(map[string]string{"LOG_LEVEL": "debug", "CONN_MAX": "7", "COOKIE_SECURE": "false"}), &got)
	if err != nil {
		t.Fatal(err)
	}
	want := settings{
		Common: config.Common{
			Env: config.Dev, Service: "user", Instance: "user-1", LogLevel: slog.LevelDebug, LogSlow: 1000,
			HTTPAddr: ":8080", GRPCAddr: ":9090", AdminAddr: ":9100",
		},
		Brokers: []string{"a:1", "b:2"}, TTL: 10 * time.Minute, Max: 7, Small: 1, Ratio: 0.5,
		Password: logging.NewSecret("pw"),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %#v\nwant %#v", got, want)
	}
	if got.Password.Reveal() != "pw" {
		t.Error("the password was not read")
	}
	if d := got.LogSlow.Duration(); d != time.Second {
		t.Errorf("LOG_SLOW_MS is %v by default, want 1s", d)
	}
}

func TestLoadListsAllProblemsWithoutValues(t *testing.T) {
	const bad = "s3cr3t-value"
	var got settings
	err := config.LoadFrom(env(map[string]string{
		"APP_ENV": bad, "SERVICE_NAME": "", "LOG_LEVEL": bad, "LOG_SLOW_MS": "-1", "KAFKA_BROKERS": " , ",
		"ACCESS_TOKEN_TTL": bad, "CONN_MAX": bad, "SMALL": "128", "RATIO": bad, "COOKIE_SECURE": bad,
	}), &got)
	if err == nil {
		t.Fatal("no error")
	}
	for _, name := range []string{
		"APP_ENV", "SERVICE_NAME", "LOG_LEVEL", "LOG_SLOW_MS", "KAFKA_BROKERS", "ACCESS_TOKEN_TTL", "CONN_MAX", "SMALL", "RATIO", "COOKIE_SECURE",
	} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("%s is not in the error:\n%v", name, err)
		}
	}
	if strings.Contains(err.Error(), bad) {
		t.Errorf("a value is in the error:\n%v", err)
	}
}

func TestLoadRefusesWrongTargets(t *testing.T) {
	var nilSettings *settings
	tests := map[string]any{
		"not a pointer": settings{},
		"nil":           nil,
		"nil pointer":   nilSettings,
		"not a struct":  new(int),
		"unsupported type": &struct {
			C chan int `env:"X" default:"1"`
		}{},
		"unexported": &struct {
			x string `env:"X" default:"1"`
		}{},
	}
	for name, dst := range tests {
		t.Run(name, func(t *testing.T) {
			if err := config.LoadFrom(env(nil), dst); err == nil {
				t.Error("no error")
			}
		})
	}
}
