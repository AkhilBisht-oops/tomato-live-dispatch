"use strict";

const byId = id => document.getElementById(id);
const terminal = status => ["CANCELLED", "DELIVERED"].includes(status);
let active, timer;
const stages = ["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED"];
const headlines = {
  PLACED: "We’ve received your order.",
  ACCEPTED: "The restaurant accepted your order.",
  READY: "Your food is ready for pickup.",
  PICKED_UP: "Your food is on its way.",
  DELIVERED: "Your order has arrived. Enjoy!",
  CANCELLED: "Your order was cancelled.",
};

function progress(status) {
  byId("headline").textContent = headlines[status] || "Track your order";
  const index = stages.indexOf(status);
  byId("steps").hidden = index < 0;
  [...byId("steps").children].forEach((step, i) => {
    step.classList.toggle("done", i <= index);
    if (i === index) step.setAttribute("aria-current", "step");
    else step.removeAttribute("aria-current");
  });
}

function connection(label) {
  byId("connection").textContent = label;
  byId("connection").classList.toggle("live", label === "Live");
}

function plot(shop, home, rider, pickedUp) {
  // Local equirectangular projection in degrees, centered on the restaurant.
  const project = p => [
    (((p.lng - shop.lng + 540) % 360) - 180) * Math.cos(shop.lat * Math.PI / 180),
    shop.lat - p.lat,
  ];
  const points = [shop, home, rider].filter(Boolean).map(project);
  const extent = i => {
    const values = points.map(p => p[i]);
    const min = Math.min(...values), max = Math.max(...values);
    return { center: (min + max) / 2, size: max - min };
  };
  const x = extent(0), y = extent(1);
  const scale = Math.min(410 / Math.max(x.size, .001), 220 / Math.max(y.size, .001));
  const coords = points.map(([a,b]) => [260 + (a - x.center) * scale, 150 + (b - y.center) * scale]);
  ["shop", "home", "rider"].forEach((key, i) => {
    byId(key).style.display = coords[i] ? "" : "none";
    if (coords[i]) byId(key).setAttribute("transform", "translate(" + coords[i] + ")");
  });
  byId("past").setAttribute("d", pickedUp && rider ? "M" + coords[0] + " L" + coords[2] : "");
  const route = pickedUp ? [coords[2], coords[1]] : [coords[2], coords[0], coords[1]];
  byId("line").setAttribute("d", "M" + route.filter(Boolean).join(" L"));
}

function render(data) {
  const {status, rider_location: rider, eta_minutes: eta, distance_m: meters} = data;
  progress(status);
  byId("stage").textContent = status[0] + status.slice(1).toLowerCase().replace("_", " ");
  byId("eta").textContent = eta == null ? "—" : eta + " min";
  byId("distance").textContent = meters == null ? "—" : meters < 1000
    ? meters + " m" : (meters / 1000).toFixed(1) + " km";
  plot(data.restaurant_location, data.delivery_location, rider, status === "PICKED_UP");
  byId("note").textContent = terminal(status) ? "Tracking has ended. Your rider’s location is now private."
    : rider ? "Last rider update at " + new Date(rider.seen_at).toLocaleTimeString()
    : data.rider_id ? "Your rider is assigned. Waiting for a location update."
    : status === "READY" ? "Looking for a rider near the restaurant."
    : "You’ll see your rider here once they’re assigned.";
  if (terminal(status)) byId("line").removeAttribute("d");
}

function reset() {
  progress(null);
  byId("past").removeAttribute("d");
  for (const id of ["stage", "eta", "distance", "note"]) byId(id).textContent = "—";
  for (const id of ["shop", "home", "rider"]) byId(id).style.display = "none";
  byId("line").removeAttribute("d");
}

function busy(value) {
  clearInterval(timer);
  byId("demo").hidden = value;
  byId("replay").textContent = "Play sample delivery";
  byId("connect").hidden = value;
  byId("stop").hidden = !value;
  byId("order").disabled = byId("token").disabled = value;
}

byId("stop").onclick = () => active?.abort();
byId("form").onsubmit = async event => {
  event.preventDefault();
  if (active) return;
  active = new AbortController();
  const token = byId("token").value.trim().replace(/^Bearer\s+/i, "");
  byId("token").value = "";
  byId("message").textContent = "";
  busy(true);
  reset();
  connection("Connecting");
  try {
    const response = await fetch("/api/orders/" + byId("order").value + "/track", {
      signal: active.signal, headers: {Authorization: "Bearer " + token}, cache: "no-store",
    });
    if (response.status === 403) throw new Error("This order belongs to another account. Check the order ID and customer token.");
    if (response.status === 401) throw new Error("This token is invalid or has expired. Try a fresh customer token.");
    if (!response.ok) throw new Error((await response.json()).error.message);
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    let buffer = "";
    while (true) {
      const {done, value} = await reader.read();
      if (done) throw new Error("Tracking interrupted. Please reconnect.");
      buffer += value;
      const lines = buffer.split("\n");
      buffer = lines.pop();
      for (const line of lines) {
        if (!line.startsWith("data: ")) continue;
        const data = JSON.parse(line.slice(6));
        render(data);
        if (terminal(data.status)) {
          connection("Ended");
          return;
        }
        connection("Live");
      }
    }
  } catch (error) {
    reset();
    connection("Offline");
    if (!active.signal.aborted) byId("message").textContent = error.message;
  } finally {
    active.abort();
    active = null;
    busy(false);
  }
};

// The walkthrough is local. It never creates orders or contacts the API.
function example(step) {
  const status = stages[step];
  const travelling = status === "PICKED_UP";
  render({
    status, restaurant_location: {lat: 17.385, lng: 78.4867},
    delivery_location: {lat: 17.403, lng: 78.5207},
    rider_location: travelling ? {lat: 17.395, lng: 78.5012, seen_at: Date.now()} : null,
    eta_minutes: travelling ? 7 : null, distance_m: travelling ? 2253 : null,
  });
  connection("Sample order");
  byId("note").textContent = [
    "Waiting for the restaurant to accept the order.",
    "The kitchen is preparing the food.",
    "The food is packed. We’re looking for a nearby rider.",
    "The rider has picked up the food and is heading to your address.",
    "Delivery complete. That’s the end of this sample.",
  ][step];
}

byId("replay").onclick = () => {
  if (active) return;
  byId("message").textContent = "";
  clearInterval(timer);
  let step = 0;
  example(step);
  byId("replay").textContent = "Restart sample";
  timer = setInterval(() => {
    example(++step);
    if (step === stages.length - 1) {
      clearInterval(timer);
      byId("replay").textContent = "Play sample again";
    }
  }, 2300);
};
example(3);
