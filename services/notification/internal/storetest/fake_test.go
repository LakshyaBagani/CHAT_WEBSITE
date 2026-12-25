package storetest

import "testing"

func TestFake(t *testing.T) { Run(t, &Fake{}) }
