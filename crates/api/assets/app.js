// keeps the live part of the page current, see src/ui/live.rs. Everything else on the
// dashboard works without this script
(() => {
  const live = document.getElementById('live')
  const link = document.getElementById('link')
  const loggedOut = 4401
  let version = live.dataset.version
  let failures = 0
  let pressed = false
  let waiting = null

  function show(html) {
    // keep what the person was doing: ticked boxes, opened details and the focus
    const ticked = [...live.querySelectorAll('input:checked')].map((box) => box.id)
    const opened = [...live.querySelectorAll('details[open]')].map((details) => details.id)
    const focused = live.contains(document.activeElement) ? document.activeElement.id : ''
    const scrolled = [...live.querySelectorAll('pre')].map((pre) => pre.scrollTop)
    live.innerHTML = html
    for (const box of live.querySelectorAll('input[type=checkbox]')) {
      box.checked = ticked.includes(box.id)
    }
    for (const details of live.querySelectorAll('details')) {
      details.open = opened.includes(details.id)
    }
    live.querySelectorAll('pre').forEach((pre, i) => {
      pre.scrollTop = scrolled[i] ?? 0
    })
    if (focused) {
      document.getElementById(focused)?.focus({ preventScroll: true })
    }
  }

  // a button that is replaced between press and release would lose the click
  function release() {
    pressed = false
    setTimeout(() => {
      if (!pressed && waiting != null) {
        show(waiting)
        waiting = null
      }
    }, 0)
  }
  live.addEventListener('pointerdown', () => { pressed = true })
  addEventListener('pointerup', release)
  addEventListener('pointercancel', release)

  function status(text, on) {
    link.textContent = text
    link.classList.toggle('on', on)
  }

  function connect() {
    const query = new URLSearchParams({ page: live.dataset.page, version })
    const socket = new WebSocket(`${location.origin.replace(/^http/, 'ws')}/ui/live?${query}`)
    socket.onopen = () => {
      failures = 0
      status('Live', true)
    }
    socket.onmessage = (event) => {
      const update = JSON.parse(event.data)
      version = update.version
      if (pressed) {
        waiting = update.html
      } else {
        show(update.html)
      }
    }
    socket.onclose = (event) => {
      if (event.code === loggedOut) {
        location.reload()
        return
      }
      status('Not live, reconnecting', false)
      failures += 1
      const wait = Math.min(1000 * 2 ** (failures - 1), 15000)
      setTimeout(connect, wait / 2 + Math.random() * wait / 2)
    }
  }
  connect()
})()
