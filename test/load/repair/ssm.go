package repair

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

const (
	callLimit    = 8 * time.Second // for Send or Find with everything
	arriveWithin = 60              // seconds, else the order is not carried out any more
	mostTries    = 4
	mostPages    = 5 // of commands, with 50 on each
)

// SSM gives orders over AWS Systems Manager. It can do only what the site names:
// two documents, some services, and the machines of this run.
type SSM struct {
	client   *ssm.Client
	runID    string
	settings site.Repair
	clusters map[string]string // by host
	machines map[string]string // instance ids by host
}

// NewSSM finds the machines of the run and checks that all of them listen.
func NewSSM(ctx context.Context, s *site.Site) (*SSM, error) {
	if s.Repair == nil {
		return nil, errors.New("ssm: the site does not say what may be repaired")
	}
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(s.Repair.Region))
	if err != nil {
		return nil, fmt.Errorf("ssm: %w", cleaned{err})
	}
	return newSSM(ctx, s, cfg)
}

func newSSM(ctx context.Context, s *site.Site, cfg aws.Config) (*SSM, error) {
	x := &SSM{runID: s.RunID, settings: *s.Repair, clusters: map[string]string{}, machines: map[string]string{}}
	if x.settings.Region == "" || x.settings.Tag != s.RunID {
		return nil, errors.New("ssm: the site must name the region, and the tag of this run")
	}
	for _, d := range []Document{Diagnose, Restart} {
		if _, err := x.document(d); err != nil {
			return nil, err
		}
	}
	cfg.Region = x.settings.Region
	x.client = ssm.NewFromConfig(cfg, func(o *ssm.Options) {
		o.Retryer = retry.NewStandard(func(o *retry.StandardOptions) { o.MaxAttempts, o.MaxBackoff = mostTries, time.Second })
	})
	return x, x.find(ctx, s.Agents)
}

// find looks for the machines before the run. An order later goes only to them.
func (x *SSM) find(ctx context.Context, agents []site.Agent) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	online := map[string]string{} // ids by address
	pages := ssm.NewDescribeInstanceInformationPaginator(x.client, &ssm.DescribeInstanceInformationInput{
		Filters: []types.InstanceInformationStringFilter{{Key: aws.String("tag:run_id"), Values: []string{x.settings.Tag}}},
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("ssm: the machines are not known: %w", cleaned{err})
		}
		for _, m := range page.InstanceInformationList {
			address, id := aws.ToString(m.IPAddress), aws.ToString(m.InstanceId)
			if m.PingStatus != types.PingStatusOnline || !instanceID.MatchString(id) {
				continue
			}
			if online[address] != "" {
				return fmt.Errorf("ssm: two machines of the run have the address %s", address)
			}
			online[address] = id
		}
	}
	var missing []string
	for _, a := range agents {
		if len(x.settings.Services[a.Cluster]) == 0 {
			continue
		}
		u, err := url.Parse(a.URL)
		if err != nil {
			return fmt.Errorf("ssm: %s has no address: %w", a.Host, err)
		}
		if x.clusters[a.Host], x.machines[a.Host] = a.Cluster, online[u.Hostname()]; x.machines[a.Host] == "" {
			missing = append(missing, a.Host)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("ssm: these machines do not listen for orders: %s", strings.Join(missing, ", "))
	}
	if len(x.machines) == 0 {
		return errors.New("ssm: the site names no machine with a program that may be started again")
	}
	return nil
}

var (
	instanceID = regexp.MustCompile(`^i-[0-9a-f]{8,17}$`)
	goodToken  = regexp.MustCompile(`^[a-z0-9-]{8,64}$`)
	goodNumber = regexp.MustCompile(`^[1-9][0-9]{0,4}$`)
)

// document is the one of the site, if it is that of this run in a fixed version.
func (x *SSM) document(d Document) (site.Document, error) {
	doc := x.settings.Documents[string(d)]
	if d != Diagnose && d != Restart || doc.Name != "chat-load-"+x.runID+"-"+string(d) || !goodNumber.MatchString(doc.Version) {
		return doc, fmt.Errorf("ssm: %q in version %q is not a document of this run for %q", doc.Name, doc.Version, d)
	}
	return doc, nil
}

// allowed checks an order against the site. It returns the document and the
// machine.
func (x *SSM) allowed(o Order) (doc site.Document, machine string, err error) {
	if doc, err = x.document(o.Document); err != nil {
		return doc, "", err
	}
	kind := kindOf(o.Target.Service)
	switch machine = x.machines[o.Target.Host]; {
	case !goodToken.MatchString(o.Token):
		err = errors.New("ssm: the order has no good token")
	case !instanceID.MatchString(machine):
		err = fmt.Errorf("ssm: %q is not a machine of this run that may get orders", o.Target.Host)
	case kind != Stopped && kind != Member || !slices.Contains(x.settings.Services[x.clusters[o.Target.Host]], o.Target.Service):
		err = fmt.Errorf("ssm: %q may not be started again on %s", o.Target.Service, o.Target.Host)
	}
	return doc, machine, err
}

// Send sends an order once. Only if AWS says clearly that it was too much at once
// is it sent again.
func (x *SSM) Send(ctx context.Context, o Order) (Result, error) {
	doc, machine, err := x.allowed(o)
	if err != nil {
		return Result{Token: o.Token, Status: Failed}, err
	}
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	out, err := x.client.SendCommand(ctx, &ssm.SendCommandInput{
		DocumentName: &doc.Name, DocumentVersion: &doc.Version, InstanceIds: []string{machine},
		Parameters: map[string][]string{"service": {o.Target.Service}, "token": {o.Token}},
		Comment:    &o.Token, TimeoutSeconds: aws.Int32(arriveWithin),
	}, func(so *ssm.Options) {
		so.Retryer = retry.NewStandard(func(ro *retry.StandardOptions) {
			ro.MaxAttempts, ro.MaxBackoff = mostTries, time.Second
			ro.Retryables = []retry.IsErrorRetryable{retry.RetryableErrorCode{Codes: retry.DefaultThrottleErrorCodes}}
		})
	})
	switch {
	case err != nil && refused(err):
		return Result{Token: o.Token, Status: Failed}, fmt.Errorf("ssm: the order was refused: %w", cleaned{err})
	case err != nil:
		return Result{Token: o.Token, Status: Unclear}, fmt.Errorf("ssm: it is not clear whether the order has arrived: %w", cleaned{err})
	case out.Command == nil:
		return Result{Token: o.Token, Status: Unclear}, errors.New("ssm: the answer names no command")
	}
	return Result{Token: o.Token, Command: aws.ToString(out.Command.CommandId), Status: Running}, nil
}

// refused reports whether AWS itself has said no. After anything else the order
// may have been taken.
func refused(err error) bool {
	var answer interface{ HTTPStatusCode() int }
	return errors.As(err, &answer) && answer.HTTPStatusCode() >= 400 && answer.HTTPStatusCode() < 500 && answer.HTTPStatusCode() != http.StatusRequestTimeout
}

// Find looks an order up by its token, which is the comment of the command.
func (x *SSM) Find(ctx context.Context, o Order) (Result, error) {
	unclear := Result{Token: o.Token, Status: Unclear}
	doc, machine, err := x.allowed(o)
	if err != nil {
		return unclear, err
	}
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	id, err := x.command(ctx, o.Token, doc, machine)
	if err != nil || id == "" {
		return unclear, err
	}
	r := Result{Token: o.Token, Command: id, Status: Running}
	out, err := x.client.GetCommandInvocation(ctx, &ssm.GetCommandInvocationInput{CommandId: &id, InstanceId: &machine})
	if _, soon := errors.AsType[*types.InvocationDoesNotExist](err); soon {
		return r, nil // the machine has not got it yet
	} else if err != nil {
		return unclear, fmt.Errorf("ssm: the end of the order is not known: %w", cleaned{err})
	}
	switch out.Status {
	case types.CommandInvocationStatusPending, types.CommandInvocationStatusInProgress, types.CommandInvocationStatusDelayed, types.CommandInvocationStatusCancelling:
		return r, nil
	case types.CommandInvocationStatusSuccess:
		r.Status = Done
	default:
		r.Status, err = Failed, fmt.Errorf("ssm: the order ended as %s", clean(aws.ToString(out.StatusDetails)))
	}
	r.Text = clean(aws.ToString(out.StandardOutputContent) + "\n" + aws.ToString(out.StandardErrorContent))
	return r, err
}

// command returns the id of the command with a token, or "" if there is none yet.
func (x *SSM) command(ctx context.Context, token string, doc site.Document, machine string) (string, error) {
	pages := ssm.NewListCommandsPaginator(x.client, &ssm.ListCommandsInput{
		InstanceId: &machine, MaxResults: aws.Int32(50),
		Filters: []types.CommandFilter{{Key: types.CommandFilterKeyDocumentName, Value: &doc.Name}},
	})
	var found []string
	for i := 0; i < mostPages && pages.HasMorePages(); i++ {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return "", fmt.Errorf("ssm: the orders are not known: %w", cleaned{err})
		}
		for _, c := range page.Commands {
			if aws.ToString(c.Comment) == token && aws.ToString(c.DocumentName) == doc.Name && aws.ToString(c.DocumentVersion) == doc.Version {
				found = append(found, aws.ToString(c.CommandId))
			}
		}
	}
	if len(found) > 1 {
		return "", errors.New("ssm: two commands have the same token")
	}
	return strings.Join(found, ""), nil
}
