package ingest

import "testing"

func TestParseClock(t *testing.T) {
	for input, want := range map[string]string{
		"7 PM": "19:00", "07:30 pm": "19:30", "20:45": "20:45",
		"12am": "00:00", "12pm": "12:00", "00:00": "00:00",
	} {
		clock, err := parseClock(input)
		if err != nil || clock.Format("15:04") != want {
			t.Errorf("parseClock(%q) = %v, %v, want %s", input, clock, err, want)
		}
	}
	for _, input := range []string{"0pm", "00:00am", "13:30pm", "30pm", "7:60pm", "24:00"} {
		if _, err := parseClock(input); err == nil {
			t.Errorf("parseClock(%q) accepted invalid time", input)
		}
	}
}
