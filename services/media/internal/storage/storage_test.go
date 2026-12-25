package storage

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/minio/minio-go/v7"
)

func TestErrors(t *testing.T) {
	const id = "0f8fad5b-d9cb-469f-a165-70867728950e"
	for name, tt := range map[string]struct {
		in        error
		want      error // nil: any
		temporary bool
	}{
		"no object":  {minio.ErrorResponse{Code: "NoSuchKey", StatusCode: 404}, ErrNoObject, false},
		"no upload":  {minio.ErrorResponse{Code: "NoSuchUpload", StatusCode: 404}, ErrNoUpload, false},
		"refused":    {minio.ErrorResponse{Code: "AccessDenied", StatusCode: 403}, nil, false},
		"overloaded": {minio.ErrorResponse{Code: "SlowDown", StatusCode: 503}, nil, true},
		"no answer": {&url.Error{Op: "Put", URL: "http://minio:9000/media/f/" + id, Err: context.DeadlineExceeded},
			context.DeadlineExceeded, true},
	} {
		t.Run(name, func(t *testing.T) {
			err := translate(tt.in)
			if tt.want != nil && !errors.Is(err, tt.want) {
				t.Errorf("error %v, want %v", err, tt.want)
			}
			if isTemporary(fmt.Errorf("size: %w", err)) != tt.temporary {
				t.Errorf("isTemporary = %v", !tt.temporary)
			}
			if strings.Contains(err.Error(), id) {
				t.Errorf("the error shows the file id: %v", err)
			}
		})
	}
}
