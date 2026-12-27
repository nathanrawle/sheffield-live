(() => {
  const timeline = document.querySelector("[data-venue-timeline]");
  if (!timeline) {
    return;
  }

  const narrowQuery = window.matchMedia("(max-width: 700px)");
  let renderScheduled = false;

  function rowsForItems(items) {
    return items.reduce((rows, item) => {
      const rect = item.getBoundingClientRect();
      const row = rows.find((candidate) => Math.abs(candidate.top - rect.top) < 4);
      if (row) {
        row.items.push(item);
        return rows;
      }
      rows.push({ top: rect.top, items: [item] });
      return rows;
    }, []).map((row) => ({
      ...row,
      items: row.items.sort((left, right) => left.getBoundingClientRect().left - right.getBoundingClientRect().left),
    }));
  }

  function appendChevron(direction, color, left, top) {
    const chevron = document.createElement("span");
    chevron.className = `venue-day-chevron venue-day-chevron-${direction}`;
    chevron.setAttribute("aria-hidden", "true");
    chevron.style.setProperty("--venue-day-chevron-color", color);
    chevron.style.left = `${left}px`;
    chevron.style.top = `${top}px`;
    timeline.append(chevron);
  }

  function renderChevrons() {
    timeline.querySelectorAll(".venue-day-chevron").forEach((chevron) => chevron.remove());
    if (narrowQuery.matches) {
      return;
    }

    const timelineRect = timeline.getBoundingClientRect();
    const chevronWidth = 15;

    timeline.querySelectorAll("[data-venue-day]").forEach((day) => {
      const rows = rowsForItems(Array.from(day.querySelectorAll(".venue-timeline-item")));
      if (rows.length < 2) {
        return;
      }

      const styles = getComputedStyle(day);
      const color = styles.getPropertyValue("--venue-day-accent-muted").trim() || styles.getPropertyValue("--venue-day-accent").trim();

      rows.forEach((row, rowIndex) => {
        const firstItem = row.items[0];
        const lastItem = row.items[row.items.length - 1];
        const marker = firstItem.querySelector(".venue-day-pill");
        const firstCard = firstItem.querySelector(".event-card");
        const lastCard = lastItem.querySelector(".event-card");
        if (!marker || !firstCard || !lastCard) {
          return;
        }

        const markerRect = marker.getBoundingClientRect();
        const firstItemRect = firstItem.getBoundingClientRect();
        const firstCardRect = firstCard.getBoundingClientRect();
        const lastCardRect = lastCard.getBoundingClientRect();
        const isFirstRow = rowIndex === 0;
        const isLastRow = rowIndex === rows.length - 1;
        const top = markerRect.top + markerRect.height / 2 - timelineRect.top - 7;

        if (!isFirstRow) {
          const gutterStart = firstItemRect.left - timelineRect.left;
          const gutterEnd = firstCardRect.left - timelineRect.left;
          const left = gutterStart + Math.max(0, gutterEnd - gutterStart - chevronWidth) / 2;
          appendChevron("in", color, left, top);
        }

        if (!isLastRow) {
          appendChevron("out", color, lastCardRect.right - timelineRect.left + 4, top);
        }
      });
    });
  }

  function scheduleRender() {
    if (renderScheduled) {
      return;
    }
    renderScheduled = true;
    window.requestAnimationFrame(() => {
      renderScheduled = false;
      renderChevrons();
    });
  }

  renderChevrons();
  window.addEventListener("resize", scheduleRender);
  if (narrowQuery.addEventListener) {
    narrowQuery.addEventListener("change", scheduleRender);
  } else {
    narrowQuery.addListener(scheduleRender);
  }
  if (document.fonts) {
    document.fonts.ready.then(scheduleRender);
  }
})();

(() => {
  const carousels = document.querySelectorAll("[data-event-carousel]");
  if (carousels.length === 0) {
    return;
  }

  carousels.forEach((carousel) => {
    const slides = Array.from(carousel.querySelectorAll("[data-carousel-slide]"));
    const controls = carousel.querySelector("[data-carousel-controls]");
    const prev = carousel.querySelector("[data-carousel-prev]");
    const next = carousel.querySelector("[data-carousel-next]");
    const dots = Array.from(carousel.querySelectorAll("[data-carousel-dot]"));
    if (slides.length < 2 || !controls || !prev || !next || dots.length !== slides.length) {
      return;
    }

    let active = Math.max(0, slides.findIndex((slide) => !slide.hidden));
    if (active >= slides.length) {
      active = 0;
    }

    function show(index) {
      active = (index + slides.length) % slides.length;
      slides.forEach((slide, slideIndex) => {
        const selected = slideIndex === active;
        slide.hidden = !selected;
        slide.classList.toggle("is-active", selected);
        slide.setAttribute("aria-hidden", selected ? "false" : "true");
      });
      dots.forEach((dot, dotIndex) => {
        const selected = dotIndex === active;
        dot.classList.toggle("is-active", selected);
        if (selected) {
          dot.setAttribute("aria-current", "true");
        } else {
          dot.removeAttribute("aria-current");
        }
      });
    }

    prev.addEventListener("click", () => show(active - 1));
    next.addEventListener("click", () => show(active + 1));
    dots.forEach((dot, dotIndex) => {
      dot.addEventListener("click", () => show(dotIndex));
    });
    carousel.addEventListener("keydown", (event) => {
      if (event.key === "ArrowLeft") {
        event.preventDefault();
        show(active - 1);
      } else if (event.key === "ArrowRight") {
        event.preventDefault();
        show(active + 1);
      }
    });

    show(active);
    controls.hidden = false;
    carousel.classList.add("is-ready");
  });
})();
