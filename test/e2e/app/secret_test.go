package app

import (
	"fmt"
	"strings"
	"testing"
)

func TestSecretsAreNotPrinted(t *testing.T) {
	value := struct {
		Token Secret
		Phone Number
	}{"topsecret", "+14155550123"}
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		if text := fmt.Sprintf(format, value); strings.Contains(text, "topsecret") || strings.Contains(text, "415555") {
			t.Errorf("%s shows a secret", format)
		}
	}
}
