# Event card checks

Open the [local app](../commands.md) with a mix of short and long titles, posters and shows without posters. Include at least two dates and a date that fills more than one row.

1. Check the homepage, **All dates** and a venue page at 320, 375, 720 and 1210 CSS pixels wide. The cards should have equal heights across dates. Times, titles and venues must stay inside each card.
2. A square or portrait poster should fit in full. When no poster exists, the same illustration should follow the show to its venue page. Open that show and confirm the illustration stays off the event page.
3. Check that long titles remain available on the event page. Cards show up to three lines, or four on narrow cards.
4. Run this in the browser console on the local page. Expect a positive card count, one height, no missing paths and no horizontal overflow.

```js
(async () => {
  await document.fonts.ready
  const cards = [...document.querySelectorAll("a.event-card")]
  const heights = new Set(cards.map(card => Math.round(card.getBoundingClientRect().height)))
  const missing = []
  for (const card of cards) {
    const image = card.querySelector(".event-card-image")
    if (!image?.getBoundingClientRect().height) {
      missing.push(card.pathname)
      continue
    }
    // Include lazy images outside the viewport.
    const copy = new Image()
    copy.src = image.src
    await copy.decode().catch(() => missing.push(card.pathname))
  }
  const overflow = document.documentElement.scrollWidth > document.documentElement.clientWidth
  return { cards: cards.length, heights: [...heights], missing, overflow }
})()
```

After refreshing ingests, check a listing that has gained a real poster. The card should use the copied image and keep its height.

## Venue dates on mobile

Use a venue with several dates, including a date with multiple shows.

1. Scroll both ways at 320, 375 and 700 px. Each date should stay under the site header through its last show, then move out of the way.
2. Resize to 701 px or wider. Check that cards can share rows across dates and that arrows connect rows for the same date.

Run this in the browser console at a mobile width. It scrolls to the point where the previous date used to cover the next one. Expect `Date is clear`.

```js
(async () => {
  await document.fonts.ready
  const days = document.querySelectorAll(".venue-day-marker:not(.venue-day-marker-spacer)")
  const next = days[1]
  if (!next || innerWidth > 700) throw Error("Use a narrow venue page with at least two dates")
  const rect = element => element.getBoundingClientRect()
  const frame = () => new Promise(requestAnimationFrame)
  const start = scrollY
  try {
    scrollTo(0, 0)
    scrollBy(0, rect(next).top - 100)
    await frame()
    await frame()
    const heading = next.querySelector(".venue-day-pill")
    const { top, bottom } = rect(heading)
    if (Math.abs(top - 100) > 10) throw Error("Use a taller listing or a shorter viewport")
    for (const pill of document.querySelectorAll(".venue-day-pill")) {
      if (pill === heading || getComputedStyle(pill).visibility === "hidden") continue
      if (rect(pill).top < bottom && rect(pill).bottom > top) throw Error("Overlapping venue dates")
    }
    return "Date is clear"
  } finally {
    scrollTo(0, start)
  }
})()
```
