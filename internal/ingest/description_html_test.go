package ingest

import "testing"

func TestSemanticDescriptionTextPreservesStructuralBreaks(t *testing.T) {
	raw := `<h2>About the night</h2><p>First line<br>Second line<br><br>Next paragraph</p><hr><p>Final paragraph</p>`

	got := semanticDescriptionText(raw)
	want := "## About the night\n\nFirst line\nSecond line\n\nNext paragraph\n\n---\n\nFinal paragraph"
	if got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
}

func TestSemanticDescriptionTextConveysEmphasisAndDropsStyle(t *testing.T) {
	raw := `<p style="font-size:30px;color:red">A <strong>bold</strong> and <em>quiet</em> line.</p><style>.x{color:red}</style><p><a style="color:blue" href="https://example.test">Ticket text</a></p>`

	got := semanticDescriptionText(raw)
	want := "A **bold** and _quiet_ line.\n\nTicket text"
	if got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
}

func TestSemanticDescriptionTextPreservesInlineTagBoundaryWhitespace(t *testing.T) {
	raw := `<p>Known for supporting artists ranging from <strong>Sleater-Kinney </strong>and <strong>The Breeders </strong>to <strong>The Cribs </strong>and <strong>Stereophonics.</strong></p>`

	got := semanticDescriptionText(raw)
	want := "Known for supporting artists ranging from **Sleater-Kinney** and **The Breeders** to **The Cribs** and **Stereophonics.**"
	if got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
}

func TestSemanticDescriptionTextCollapsesRepeatedBreaks(t *testing.T) {
	raw := `One<br><br><br>Two<br />Three`

	got := semanticDescriptionText(raw)
	want := "One\n\nTwo\nThree"
	if got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
}

func TestSemanticDescriptionTextPreservesEntities(t *testing.T) {
	for _, tc := range []struct {
		name, raw, want string
	}{
		{"bold", `<p>We <strong>&lt;3</strong> this band.</p><p>Tickets on sale now. <a href=x>Buy</a> here</p>`, "We **<3** this band.\n\nTickets on sale now. Buy here"},
		{"italic", `<p>We<em>&nbsp;&#60;3&nbsp;</em>this <a href=x>band</a></p>`, "We _<3_ this band"},
		{"heading", `<h2>We &lt;3 this band</h2><p><a href=x>Tickets</a></p>`, "## We <3 this band\n\nTickets"},
		{"ordinary", `<p>&lt;3 &amp; &amp;lt; &lt;b&gt;</p>`, "<3 & &lt; <b>"},
		{"nested", `<h2><strong><em>&lt;3 &amp; &amp;lt; &lt;b&gt;</em></strong></h2><script>drop</script><style>drop</style><p>Tickets</p>`, "## **_<3 & &lt; <b>_**\n\nTickets"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := semanticDescriptionText(tc.raw); got != tc.want {
				t.Fatalf("description = %q, want %q", got, tc.want)
			}
		})
	}
}
