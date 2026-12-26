package web

import (
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"sheffield-live/internal/domain"
)

const calendarSuffix = "/calendar.ics"

func serveEventCalendar(w http.ResponseWriter, event domain.Event, venue domain.Venue, now time.Time) {
	const timestamp = "20060102T150405Z"
	var body strings.Builder
	line := func(value string) {
		// RFC 5545 counts octets, including the space on each continuation line.
		width := 0
		for _, r := range value {
			size := utf8.RuneLen(r)
			if width+size > 75 {
				body.WriteString("\r\n ")
				width = 1
			}
			body.WriteRune(r)
			width += size
		}
		body.WriteString("\r\n")
	}
	line("BEGIN:VCALENDAR")
	line("VERSION:2.0")
	line("PRODID:-//Sheffield Live//Events//EN")
	line("BEGIN:VEVENT")
	line("UID:" + calendarText(event.Slug) + "@sheaflive.com")
	line("DTSTAMP:" + now.UTC().Format(timestamp))
	line("DTSTART:" + event.Start.UTC().Format(timestamp))
	if event.HasEnd() {
		line("DTEND:" + event.End.UTC().Format(timestamp))
	}
	title := publicEventTitle(event, map[string]string{venue.Slug: venue.Name})
	line("SUMMARY:" + calendarText(title))
	var location []string
	for _, part := range []string{eventRoomText(event), venue.Name, formatVenueAddress(venue.Name, venue.Address)} {
		if part = strings.Join(strings.Fields(part), " "); part != "" {
			location = append(location, part)
		}
	}
	if len(location) > 0 {
		line("LOCATION:" + calendarText(strings.Join(location, ", ")))
	}
	switch {
	case strings.EqualFold(event.Status, "cancelled"), strings.EqualFold(event.Status, "canceled"):
		line("STATUS:CANCELLED")
	case event.PublicationState == domain.PublicationStateProvisional, strings.EqualFold(event.Status, "tentative"):
		line("STATUS:TENTATIVE")
	}
	line("END:VEVENT")
	line("END:VCALENDAR")
	w.Header().Set("Content-Type", "text/calendar; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="sheffield-live.ics"`)
	_, _ = w.Write([]byte(body.String()))
}

func calendarText(text string) string {
	return strings.NewReplacer("\\", "\\\\", "\r\n", "\\n", "\n", "\\n", "\r", "\\n", ";", "\\;", ",", "\\,").Replace(text)
}
