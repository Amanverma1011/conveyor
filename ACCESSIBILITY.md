# Accessibility

This is about the dashboard at `/ui`, the only user interface in this repository.

## What it does

- Every page works with the keyboard alone, with a visible focus and a link that skips to the
  content.
- Pages use headings, lists, table headers and labels, so a screen reader can move through them.
  Buttons that repeat in a list name what they act on.
- States are written as words. Color only supports them.
- It follows the light or dark setting of the system.
- Pages reflow from 320 CSS pixels up without scrolling sideways. Tables become cards.
- Everything except live updates works without JavaScript.
- Live updates keep the focus, ticked boxes and opened sections. Numbers that change every
  second are not announced; the connection state and the result of an action are.

## How it is checked

Each page was checked with axe-core at 1280 and 320 pixels, in light and dark, on 29 December
2026, with no violations left. That finds only part of the possible problems. Nobody has tested
the dashboard with a screen reader yet.

## Known limits

- The chart of the last minute has a text summary, but not its single values.
- A page that changes every second can be hard to read with a screen reader or strong
  magnification. There is no switch to pause it. Turning JavaScript off for the site does that.

Found a problem? Open an issue with the page, your browser and any assistive technology.
