package main

import (
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
)

func TestSettings(t *testing.T) {
	base := map[string]string{
		"APP_ENV": "dev", "SERVICE_NAME": "media", "INSTANCE_ID": "media-1", "POSTGRES_DSN": "postgres://x", "KAFKA_BROKERS": "kafka:9092",
		"USER_ADDR": "dns:///user:9090", "CONNECTION_ADDR": "dns:///connection:9090",
		"S3_ENDPOINT": "minio:9000", "S3_PUBLIC_ENDPOINT": "http://localhost:19000", "S3_ACCESS_KEY": "media", "S3_SECRET_KEY": "k-3f9a",
	}
	for name, tt := range map[string]struct {
		change  map[string]string
		problem string // "": none
	}{
		"dev":                     {nil, ""},
		"prod":                    {map[string]string{"APP_ENV": "prod", "S3_PUBLIC_ENDPOINT": "https://files.example.com"}, ""},
		"open addresses in prod":  {map[string]string{"APP_ENV": "prod"}, "S3_PUBLIC_ENDPOINT"},
		"public endpoint no host": {map[string]string{"S3_PUBLIC_ENDPOINT": "localhost:19000"}, "S3_PUBLIC_ENDPOINT"},
		"no secret":               {map[string]string{"S3_SECRET_KEY": ""}, "S3_SECRET_KEY"},
		"address for too long":    {map[string]string{"URL_TTL": "169h"}, "URL_TTL"},
		"files never kept":        {map[string]string{"FILE_TTL": "0s"}, "FILE_TTL"},
		"no wait":                 {map[string]string{"UNLINKED_WAIT": "0s"}, "UNLINKED_WAIT"},
	} {
		t.Run(name, func(t *testing.T) {
			var s settings
			err := config.LoadFrom(func(key string) (string, bool) {
				if v, changed := tt.change[key]; changed {
					return v, true
				}
				v, ok := base[key]
				return v, ok
			}, &s)
			if err == nil {
				err = s.check()
			}
			if tt.problem == "" && err != nil || tt.problem != "" && (err == nil || !strings.Contains(err.Error(), tt.problem)) {
				t.Errorf("got %v, want a problem with %q", err, tt.problem)
			}
		})
	}
}
