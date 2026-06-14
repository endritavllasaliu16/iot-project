"use strict";

const COLORS = {
	free: "#2ecc71",
	moderate: "#f1c40f",
	heavy: "#e67e22",
	severe: "#e74c3c",
	unknown: "#8b98a5",
};

const map = L.map("map", { zoomControl: true }).setView([42.66, 21.16], 13);
const tiles = L.tileLayer(
	"https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png",
	{
		maxZoom: 19,
		attribution: "© OpenStreetMap",
	},
).addTo(map);

// Offline safety: if map tiles can't be fetched (e.g. no internet in the demo
// room), the page must still work. Coloured sensor markers are SVG overlays and
// render regardless of tiles; we just flag that the basemap is unavailable.
let offlineFlagged = false;
tiles.on("tileerror", () => {
	if (offlineFlagged) return;
	offlineFlagged = true;
	document.getElementById("map").classList.add("offline");
	const badge = document.createElement("div");
	badge.className = "offline-badge";
	badge.textContent = "offline map — sensor positions still live";
	document.querySelector(".map-panel").appendChild(badge);
});

const markers = {}; // sensor_id -> Leaflet marker
let selected = null; // currently selected sensor_id
let chart = null;

function fmtTime(iso) {
	if (!iso) return "–";
	const d = new Date(iso);
	return d.toLocaleTimeString();
}

function updateMarkers(sensors) {
	sensors.forEach((s) => {
		const color = COLORS[s.congestion_level] || COLORS.unknown;
		const popup =
			`<b>${s.name}</b><br>${s.congestion_level || "no data"}` +
			(s.avg_speed != null
				? `<br>${s.avg_speed} km/h · ${s.vehicles} veh`
				: "");
		if (!markers[s.sensor_id]) {
			const m = L.circleMarker([s.lat, s.lon], {
				radius: 11,
				color: "#0b0e12",
				weight: 2,
				fillColor: color,
				fillOpacity: 0.9,
			})
				.addTo(map)
				.bindPopup(popup);
			m.on("click", () => selectSensor(s.sensor_id, s.name));
			markers[s.sensor_id] = m;
		} else {
			markers[s.sensor_id]
				.setStyle({ fillColor: color })
				.setPopupContent(popup);
		}
	});
}

function updateStats(stats) {
	document.getElementById("stat-sensors").textContent = stats.sensor_count;
	document.getElementById("stat-speed").textContent = stats.avg_network_speed;
	document.getElementById("stat-vehicles").textContent = stats.total_vehicles;
	document.getElementById("stat-alerts").textContent = stats.active_alerts;
}

function updateAlerts(alerts) {
	const ul = document.getElementById("alerts");
	if (!alerts.length) {
		ul.innerHTML = '<li class="muted">No alerts yet…</li>';
		return;
	}
	ul.innerHTML = alerts
		.map(
			(a) => `
    <li class="${a.severity}">
      <div>${a.message}</div>
      <div class="when">${a.alert_type} · ${fmtTime(a.alert_ts)}</div>
    </li>`,
		)
		.join("");
}

async function selectSensor(id, name) {
	selected = id;
	document.getElementById("chart-title").textContent =
		`${name} — speed & occupancy`;
	await refreshChart();
}

async function refreshChart() {
	if (!selected) return;
	const res = await fetch(`/api/sensor/${selected}/series`);
	const data = await res.json();

	const labels = data.series.map((p) => fmtTime(p.window_start));
	const speed = data.series.map((p) => p.avg_speed);
	const occ = data.series.map((p) => p.avg_occupancy);

	if (!chart) {
		chart = new Chart(document.getElementById("chart"), {
			type: "line",
			data: {
				labels,
				datasets: [
					{
						label: "Avg speed (km/h)",
						data: speed,
						borderColor: "#4da3ff",
						backgroundColor: "rgba(77,163,255,.15)",
						tension: 0.3,
						fill: true,
					},
					{
						label: "Occupancy (%)",
						data: occ,
						borderColor: "#e67e22",
						backgroundColor: "rgba(230,126,34,.10)",
						tension: 0.3,
						fill: true,
					},
				],
			},
			options: {
				animation: false,
				scales: {
					y: {
						beginAtZero: true,
						suggestedMax: 110,
						ticks: { color: "#8b98a5" },
					},
					x: { ticks: { color: "#8b98a5", maxTicksLimit: 8 } },
				},
				plugins: { legend: { labels: { color: "#e6edf3" } } },
			},
		});
	} else {
		chart.data.labels = labels;
		chart.data.datasets[0].data = speed;
		chart.data.datasets[1].data = occ;
		chart.update();
	}

	const predEl = document.getElementById("prediction");
	if (data.prediction) {
		predEl.classList.remove("hidden");
		predEl.innerHTML =
			`🤖 AI forecast (next window): congestion <b>${data.prediction.predicted_congestion}</b>, ` +
			`speed <b>${data.prediction.predicted_speed} km/h</b>`;
	} else {
		predEl.classList.add("hidden");
	}
}

function connect() {
	const proto = location.protocol === "https:" ? "wss" : "ws";
	const sock = new WebSocket(`${proto}://${location.host}/ws`);
	const dot = document.getElementById("conn-dot");
	const text = document.getElementById("conn-text");

	sock.onopen = () => {
		dot.className = "dot on";
		text.textContent = "live";
	};
	sock.onclose = () => {
		dot.className = "dot off";
		text.textContent = "reconnecting…";
		setTimeout(connect, 2000);
	};
	sock.onmessage = (ev) => {
		const snap = JSON.parse(ev.data);
		updateMarkers(snap.sensors);
		updateStats(snap.stats);
		updateAlerts(snap.alerts);
		if (selected) refreshChart();
	};
}

connect();
