package ingest

import (
	"fmt"
	"strings"
	"time"
)

func parseClock(value string) (time.Time, error) {
	clock := strings.ToLower(strings.Join(strings.Fields(value), ""))
	// Go accepts hour zero with AM/PM, but a 12-hour clock starts at one.
	if strings.HasSuffix(clock, "am") || strings.HasSuffix(clock, "pm") {
		hour, _, _ := strings.Cut(clock[:len(clock)-2], ":")
		if hour == "0" || hour == "00" {
			return time.Time{}, fmt.Errorf("invalid hour in time %q", value)
		}
	}
	for _, layout := range []string{"3:04pm", "3pm", "15:04"} {
		if parsed, err := time.Parse(layout, clock); err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported time %q", value)
}
