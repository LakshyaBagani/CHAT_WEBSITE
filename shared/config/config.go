// Package config reads environment variables into a struct, once, in main.
package config

import (
	"encoding"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// Env is the kind of installation.
type Env string

const (
	Dev  Env = "dev"
	Prod Env = "prod"
)

// UnmarshalText accepts only the known values.
func (e *Env) UnmarshalText(text []byte) error {
	switch v := Env(text); v {
	case Dev, Prod:
		*e = v
		return nil
	}
	return errors.New("must be dev or prod")
}

// Millis is a number of milliseconds, for a variable whose name ends in _MS.
type Millis uint32

// Duration converts it.
func (m Millis) Duration() time.Duration { return time.Duration(m) * time.Millisecond }

// Common has the settings of every service. Embed it in the service's struct.
type Common struct {
	Env          Env        `env:"APP_ENV"`
	Service      string     `env:"SERVICE_NAME"`
	Instance     string     `env:"INSTANCE_ID"`
	LogLevel     slog.Level `env:"LOG_LEVEL" default:"info"`
	LogSlow      Millis     `env:"LOG_SLOW_MS" default:"1000"` // 0: slow requests get no line
	HTTPAddr     string     `env:"HTTP_ADDR" default:":8080"`
	GRPCAddr     string     `env:"GRPC_ADDR" default:":9090"`
	AdminAddr    string     `env:"ADMIN_ADDR" default:":9100"`
	OTLPEndpoint string     `env:"OTEL_EXPORTER_OTLP_ENDPOINT" default:""` // empty: no export
	Profiles     bool       `env:"ADMIN_PROFILES" default:"false"`         // see telemetry.Options
}

// Load fills the struct that dst points to from the environment.
//
// Fields are tagged `env:"NAME"`. A field without a `default:"..."` tag must be
// set. An empty variable counts as not set. Supported types: string, bool,
// integers, floats, time.Duration, []string (separated by commas), and types
// with UnmarshalText. Structs without an env tag are filled field by field.
//
// The error lists every problem. It names variables and never prints a value.
func Load(dst any) error { return LoadFrom(os.LookupEnv, dst) }

// LoadFrom is Load with another source than the process environment.
func LoadFrom(lookup func(string) (string, bool), dst any) error {
	v := reflect.ValueOf(dst)
	if v.Kind() != reflect.Pointer || v.IsNil() || v.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("config: need a pointer to a struct, got %T", dst)
	}
	if err := errors.Join(fill(lookup, v.Elem())...); err != nil {
		return fmt.Errorf("config:\n%w", err)
	}
	return nil
}

func fill(lookup func(string) (string, bool), v reflect.Value) []error {
	var problems []error
	for i := range v.NumField() {
		field := v.Type().Field(i)
		name, tagged := field.Tag.Lookup("env")
		if !tagged {
			if field.IsExported() && field.Type.Kind() == reflect.Struct {
				problems = append(problems, fill(lookup, v.Field(i))...)
			}
			continue
		}
		if !field.IsExported() {
			problems = append(problems, fmt.Errorf("%s: field %s is not exported", name, field.Name))
			continue
		}
		text, _ := lookup(name)
		if text == "" {
			def, optional := field.Tag.Lookup("default")
			if !optional {
				problems = append(problems, fmt.Errorf("%s: missing", name))
				continue
			}
			if def == "" {
				continue // the zero value
			}
			text = def
		}
		if err := set(v.Field(i), text); err != nil {
			problems = append(problems, fmt.Errorf("%s: %w", name, err))
		}
	}
	return problems
}

// set parses text into v. Its errors never contain text, because it can be a
// secret.
func set(v reflect.Value, text string) error {
	switch p := v.Addr().Interface().(type) {
	case *time.Duration:
		d, err := time.ParseDuration(text)
		if err != nil {
			return errors.New("not a duration such as 500ms or 10s")
		}
		*p = d
		return nil
	case *Env:
		return p.UnmarshalText([]byte(text)) // its message is safe and helpful
	case encoding.TextUnmarshaler:
		if err := p.UnmarshalText([]byte(text)); err != nil {
			return fmt.Errorf("not a valid %s", v.Type())
		}
		return nil
	case *[]string:
		var list []string
		for part := range strings.SplitSeq(text, ",") {
			if part = strings.TrimSpace(part); part != "" {
				list = append(list, part)
			}
		}
		if len(list) == 0 {
			return errors.New("the list is empty")
		}
		*p = list
		return nil
	}

	switch v.Kind() {
	case reflect.String:
		v.SetString(text)
	case reflect.Bool:
		b, err := strconv.ParseBool(text)
		if err != nil {
			return errors.New("not true or false")
		}
		v.SetBool(b)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(text, 10, v.Type().Bits())
		if err != nil {
			return errors.New("not a whole number in range")
		}
		v.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(text, 10, v.Type().Bits())
		if err != nil {
			return errors.New("not a positive whole number in range")
		}
		v.SetUint(n)
	case reflect.Float32, reflect.Float64:
		f, err := strconv.ParseFloat(text, v.Type().Bits())
		if err != nil {
			return errors.New("not a number")
		}
		v.SetFloat(f)
	default:
		return fmt.Errorf("type %s is not supported", v.Type())
	}
	return nil
}
