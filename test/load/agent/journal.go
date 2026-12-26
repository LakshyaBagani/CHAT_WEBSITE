package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
)

// journal follows the log of systemd, which has that of the kernel too. Without
// "all", long texts would be missing.
func journal(ctx context.Context, since time.Time, f func(e logs.Entry)) error {
	cmd := exec.CommandContext(ctx, "journalctl", "--output=json", "--all", "--follow", "--no-tail", "--since=@"+strconv.FormatInt(since.Unix(), 10)) //nolint:gosec // no input
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("journalctl: %w", err)
	}
	lines := bufio.NewReaderSize(out, 64<<10)
	for {
		line, err := lines.ReadBytes('\n')
		if len(line) > 1 {
			if e, ok := journalEntry(line); ok {
				f(e)
			}
		}
		if err != nil {
			break
		}
	}
	if err := cmd.Wait(); ctx.Err() == nil {
		return fmt.Errorf("journalctl has ended: %w", err)
	}
	return ctx.Err()
}

// journalEntry reads one entry. Those of containers are left out, because Docker
// gives them too.
func journalEntry(raw []byte) (logs.Entry, bool) {
	var j map[string]any
	if json.Unmarshal(raw, &j) != nil {
		return logs.Entry{}, false
	}
	get := func(key string) string { s, _ := j[key].(string); return s }
	if get("CONTAINER_ID") != "" {
		return logs.Entry{}, false
	}
	us, err := strconv.ParseInt(get("__REALTIME_TIMESTAMP"), 10, 64)
	if err != nil {
		return logs.Entry{}, false
	}
	text := get("MESSAGE")
	if bytes, ok := j["MESSAGE"].([]any); ok { // text that is not good UTF-8
		var b strings.Builder
		for _, v := range bytes {
			n, _ := v.(float64)
			b.WriteByte(byte(n))
		}
		text = strings.ToValidUTF8(b.String(), "?")
	}
	if text = strings.TrimSpace(text); text == "" {
		return logs.Entry{}, false
	}
	service := strings.TrimSuffix(get("_SYSTEMD_UNIT"), ".service")
	if service == "" || strings.HasPrefix(service, "session-") || strings.HasPrefix(service, "user@") {
		service = get("SYSLOG_IDENTIFIER")
	}
	level := logs.LevelOf(text, "")
	if p, err := strconv.Atoi(get("PRIORITY")); err == nil {
		switch {
		case p <= 3:
			level = logs.Error
		case p == 4 && !level.AtLeast(logs.Warn):
			level = logs.Warn
		}
	}
	return logs.Entry{Time: time.UnixMicro(us).UTC(), Service: service, Level: level, Text: text[:min(len(text), longestLine)]}, true
}
