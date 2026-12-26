package web

import (
	"net/url"
	"strings"

	"sheffield-live/internal/domain"
	"sheffield-live/internal/ingest"
)

const washingtonProgramme = "https://thewashington.pub/events"

// Keep visitor information separate from imported venue evidence and review decisions.
var venueContacts = map[string]struct {
	website  string
	address  string
	replaces string
}{
	"alder": {
		website:  "https://linktr.ee/alderbar",
		address:  "Unit 111–112 JC Albyn, Percy Street, Neepsend, Sheffield S3 8BT",
		replaces: "Unit 111, J C Albyn Complex, Percy St, Neepsend, Sheffield S3 8BT, United Kingdom, Sheffield, S3 8BT, GB",
	},
	"crookes-club": {
		website: "https://crookesclub.co.uk/",
		address: "Mulehouse Road, Crookes, Sheffield S10 1TD",
	},
	"delicious-clam": {
		website: "https://www.deliciousclam.co.uk/events",
		address: "12 Exchange Street, Sheffield S2 5TS",
	},
	"drama-studio": {
		website: "https://performancevenues.group.shef.ac.uk/hire-spaces/drama-studio/",
		address: "Shearwood Road, Sheffield S10 2TD",
	},
	"firth-hall": {
		website: "https://performancevenues.group.shef.ac.uk/hire-spaces/firth-hall/",
		address: "Firth Court, Western Bank, Sheffield S10 2TN",
	},
	"foundry": {
		website:  "https://foundrysu.com/",
		address:  "Sheffield Students' Union, Western Bank, Sheffield S10 2TG",
		replaces: "SHEFFIELD STUDENTS' UNION, WESTERN BARNK, Sheffield, South Yorkshire, S10 2TG, United Kingdom",
	},
	"hagglers-corner": {
		website: "https://hagglerscorner.co.uk/",
		address: "586 Queens Road, Lowfield, Sheffield S2 4DU",
	},
	"hallamshire-hotel": {
		website: "https://hallamshirehotel.pub/",
		address: "182 West Street, Sheffield S1 4ET",
	},
	"network": {
		website:  "https://www.networksheffield.co.uk/events/",
		address:  "14–16 Matilda Street, Sheffield S1 4QD",
		replaces: "14 Matilda St, Sheffield City Centre, Sheffield S1, UK",
	},
	"o2-academy-2": {
		website:  "https://www.academymusicgroup.com/o2academysheffield",
		address:  "37-43 Arundel Gate, Sheffield S1 2PN",
		replaces: "Sheffield, 37-43 Arundel Gate, Sheffield, S1 2PN, United Kingdom",
	},
	"octagon-centre": {
		website: "https://performancevenues.group.shef.ac.uk/hire-spaces/octagon-centre/",
		address: "Clarkson Street, Sheffield S10 2TQ",
	},
	"the-washington": {
		website: washingtonProgramme,
		address: "79 Fitzwilliam Street, Sheffield S1 4JP",
	},
}

func publicVenue(v domain.Venue) domain.Venue {
	contact := venueContacts[v.Slug]
	v.Website = publicWebsite(v.Website)
	if v.Website == "" {
		v.Website = contact.website
	}
	// Only replace a non-empty address when it still matches the faulty import.
	v.Address = strings.TrimSpace(v.Address)
	if v.Address == "" || (v.ValidationState == domain.ValidationStateProvisional &&
		strings.Join(strings.Fields(v.Address), " ") == contact.replaces) {
		v.Address = contact.address
	}
	v.Neighbourhood = strings.TrimSpace(v.Neighbourhood)
	return v
}

func publicWebsite(raw string) string {
	raw = strings.TrimSpace(raw)
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return ""
	}
	// Google Calendar event links send signed-out visitors to a product page.
	switch strings.ToLower(u.Hostname()) {
	case "calendar.google.com", "calendar.googleapis.com":
		return ""
	case "google.com", "www.google.com", "www.googleapis.com":
		if u.Path == "/calendar" || strings.HasPrefix(u.Path, "/calendar/") {
			return ""
		}
	}
	if ingest.IsCalendarURL(raw) {
		return ""
	}
	return raw
}

func publicListing(event domain.Event, venue domain.Venue) (string, string) {
	for _, candidate := range []string{event.OfficialListingURL, event.SourceURL} {
		if listing := publicWebsite(candidate); listing != "" {
			return listing, "View official listing"
		}
	}
	if venue.Website == washingtonProgramme {
		return venue.Website, "View venue programme"
	}
	return venue.Website, "View venue website"
}
