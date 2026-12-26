package web

import (
	"net/url"
	"time"

	"sheffield-live/internal/domain"
)

type EventBoard struct {
	Filters   EventFilters
	DateRange string
	Sections  []EventSection
	LaterURL  string
}

type EventSection struct {
	ID     string
	Title  string
	Date   time.Time
	Events []EventCardView
}

type EventFilters struct {
	Window string
	Venue  string
	Area   string
}

func (f EventFilters) URL(window string) string {
	q := url.Values{"window": {window}}
	if f.Venue != "" {
		q.Set("venue", f.Venue)
	}
	if f.Area != "" {
		q.Set("area", f.Area)
	}
	return "/events?" + q.Encode()
}

func (p eventPresenter) Board(events []domain.Event, filters EventFilters, now time.Time) EventBoard {
	today := localDayStart(now, p.loc)
	start, end := eventWindowBounds(today, filters.Window)
	board := EventBoard{Filters: filters, DateRange: eventDateRange(start, end)}
	for _, event := range sortEventsForDisplay(upcomingEvents(events, now, p.loc)) {
		day := localDayStart(event.Start, p.loc)
		if day.Before(today) {
			// A show still running after midnight belongs on today's board.
			day = today
		}
		if day.Before(start) {
			continue
		}
		id := "day-" + day.Format(time.DateOnly)
		if !end.IsZero() && !day.Before(end) {
			board.LaterURL = filters.URL("all") + "#" + id
			break
		}
		n := len(board.Sections)
		if n == 0 || !board.Sections[n-1].Date.Equal(day) {
			if filters.Window == "" {
				switch {
				case day.Equal(today):
					id = "tonight"
				case day.Equal(today.AddDate(0, 0, 1)):
					id = "tomorrow"
				}
			}
			board.Sections = append(board.Sections, EventSection{ID: id, Title: dateSectionTitle(day, now, p.loc), Date: day})
		}
		section := &board.Sections[len(board.Sections)-1]
		section.Events = append(section.Events, p.Card(event, eventCardLocationFull))
	}
	return board
}

func eventWindowBounds(today time.Time, window string) (start, end time.Time) {
	switch window {
	case "all":
		return today, time.Time{}
	case "today", "tonight":
		return today, today.AddDate(0, 0, 1)
	case "week":
		return today, today.AddDate(0, 0, 7)
	case "weekend":
		return weekendWindow(today, today.Location())
	default:
		// The home board covers tonight, tomorrow and seven more days.
		return today, today.AddDate(0, 0, 9)
	}
}

func eventDateRange(start, end time.Time) string {
	if end.IsZero() {
		return "All upcoming dates"
	}
	last := end.AddDate(0, 0, -1)
	if start.Equal(last) {
		return start.Format("2 Jan 2006")
	}
	first := start.Format("2 Jan")
	if start.Year() != last.Year() {
		first = start.Format("2 Jan 2006")
	}
	return first + " – " + last.Format("2 Jan 2006")
}
