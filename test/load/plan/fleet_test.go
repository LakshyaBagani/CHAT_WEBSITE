package plan

import (
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"
)

// TestTheFleetsFitIntoTheCap: every machine is counted, also the workers and the control
// host, and no fleet has more than the owner allows.
func TestTheFleetsFitIntoTheCap(t *testing.T) {
	if MostVCPUs != 300 {
		t.Fatalf("somebody has raised the cap to %d", MostVCPUs)
	}
	for name, want := range map[string]struct{ vcpus, backend, load int }{BK300: {300, 256, 40}, BK200: {200, 156, 40}} {
		f := FleetOf(name)
		load, control := 4*f.Workers, 4
		backend := 4*f.App + 4*f.Bookies + 8*f.Kafka + 4*f.Calls
		if f.Machines != f.App+f.Bookies+f.Kafka+f.Calls+f.Workers+1 || f.VCPUs != backend+load+control || f.VCPUs > MostVCPUs {
			t.Errorf("%s: %+v has %d vCPUs", name, f, backend+load+control)
		}
		if f.VCPUs != want.vcpus || backend != want.backend || load != want.load {
			t.Errorf("%s has %d for the backend and %d for the load", name, backend, load)
		}
		if GoalCrowd/f.Workers > 20_100 {
			t.Errorf("%s: %d users a worker", name, GoalCrowd/f.Workers)
		}
	}
	if copies := 0.80 + 0.18*10 + 0.02*100; math.Abs(copies-4.6) > 1e-9 {
		t.Errorf("%.2f copies a message", copies)
	}
	for name, want := range map[string]bool{BK300: true, BK200: true, BKSmall: false, Fixed200: false, FixedSmall: false, Axes250: false, "": false} {
		if Agreed(name) != want {
			t.Errorf("Agreed(%q) = %v", name, !want)
		}
	}
}

// TestThePricesAreForTheseFleets compares the machines with those in the bill.
func TestThePricesAreForTheseFleets(t *testing.T) {
	raw, err := os.ReadFile("../../../deploy/aws/prices.json")
	if err != nil {
		t.Skip("there is no deploy/aws here: ", err)
	}
	var list struct {
		Lines []struct {
			ID       string             `json:"id"`
			Quantity map[string]float64 `json:"quantity"`
		} `json:"lines"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatal(err)
	}
	cores := map[string]int{".large": 2, "g.xlarge": 4, ".2xlarge": 8}
	for _, profile := range []string{BK300, BK200} {
		machines, vcpus := 0, 0
		for _, line := range list.Lines {
			for size, n := range cores {
				if strings.HasSuffix(line.ID, size) && strings.Contains(line.ID, "/") && !strings.HasPrefix(line.ID, "redis") && !strings.HasPrefix(line.ID, "postgres") {
					machines += int(line.Quantity[profile])
					vcpus += n * int(line.Quantity[profile])
				}
			}
		}
		if f := FleetOf(profile); machines != f.Machines || vcpus != f.VCPUs {
			t.Errorf("%s: prices.json has %d machines with %d vCPUs", profile, machines, vcpus)
		}
	}
}
