# Aero-Orbital Global Weather & Spherical Doppler Radar Workbench (`v6.1`)

An interactive, single-file PyQt6 desktop application (`main.py`) that projects live global **Doppler weather radar** and **24-city synoptic weather telemetry** directly onto a rotating 3D orthographic Earth globe, paired with selectable satellite/street basemaps, orbital/lunar ephemeris, real-time DSP signal analysis, and **\~350-word AI weather & telemetry briefings** powered by the Gemini Interactions API.

---

## What It Is For

`main.py` combines four real-time tools inside one lightweight Python desktop window:

1. **Global Weather & Spherical Doppler Radar** — Wraps live **RainViewer** composite radar tiles across a rotatable 3D Earth sphere (Web Mercator-to-orthographic projection) and plots **24 major world cities** from a single batched **Open-Meteo** API call.
2. **Multi-View Earth Display** — Switches between **Regular View** (offline vector/Lambertian neon globe), **NASA View** (NASA GIBS Blue Marble day + VIIRS city lights night blended across the live solar terminator), and **Google View** (official Google Map Tiles API v1 Hybrid/Roadmap when keyed, or cached OpenStreetMap fallback).
3. **Orbital & DSP Telemetry Engine** — Tracks Sun/Moon geometry (Skyfield/DE421 optional, offline Keplerian built in), 12 propagated satellites (LEO/SSO/POL/MEO/GEO), and a 12-channel zero-phase SOS filter bank with Welch PSD, $12 \times 12$ Hilbert PLV coherence matrix, Shannon entropy, and 1D Kalman smoothing.
4. **AI Synoptic Briefing Terminal** — Streams structured, \~350-word engineering and meteorological briefings using **Google GenAI SDK (`google-genai`)**, or produces an instant \~350-word local heuristic report when running offline without an API key.

---

## Why Use It

* **No heavy GIS or browser stack required:** Everything runs natively in Python/PyQt6 with vectorized NumPy rendering—smooth dragging, zooming, and real-time updates without launching Electron or a local web server.
* **Offline-resilient:** Basemap tiles are disk-cached under `./telemetry_out/tile_cache/`, ephemeris works without internet, and the Gemini briefing terminal falls back cleanly to a live data-driven \~350-word heuristic generator.
* **Built-in data integrity:** Telemetry is logged simultaneously to **SQLite3 (WAL mode)**, **CSV**, rotating **JSONL**, and a CRC32-verified binary `.mccos` stream that you can audit from the CLI or UI.
* **Zero-key startup:** Open-Meteo, RainViewer, NASA GIBS, and the OSM fallback work out of the box with no API keys required.

---

## Requirements & Installation

Requires **Python 3.10+**. Install the core dependencies:

```bash
pip install -U PyQt6 numpy scipy skyfield google-genai pydantic
```

*(Optional)* For MNE-Python bridge support:

```bash
pip install -U "mne[full-pyqt6]"
```

---

## How to Run `main.py`

Navigate to your project folder and launch:

```bash
cd ~/Desktop/OrbitalEarthWeatherOverviewPython
python3 -m py_compile main.py && python3 main.py
```

### Optional Environment Variables

You can either export API keys in your shell or paste them directly into the password-masked fields inside the app UI:

```bash
# Optional: enables live ~350-word Gemini streaming briefings
export GEMINI_API_KEY="your-gemini-api-key"

# Optional: enables official Google Map Tiles API v1 (Hybrid Satellite / Roadmap)
export GOOGLE_MAPS_API_KEY="your-google-maps-api-key"

python3 main.py
```

* Leaving `GOOGLE_MAPS_API_KEY` blank automatically uses disk-cached `z=2` OpenStreetMap tiles for **Google View**.
* Leaving `GEMINI_API_KEY` blank automatically uses the local \~350-word heuristic briefing generator.

### Verify a Saved `.mccos` Telemetry File

```bash
python3 main.py --verify telemetry_out/stream.mccos
```

---

## How to Use the Interface

### 1. Navigating the 3D Earth Globe

* **Spin / Rotate:** Left-click and drag anywhere on the globe.
* **Zoom:** Scroll the mouse wheel in or out.
* **Inspect a City:** Hover your mouse over any plotted city badge to open its live weather card (temperature, humidity, cloud cover, barometric pressure, precipitation, wind speed/direction, and WMO condition).
* **Precipitation Pulse Rings:** Cities actively receiving measurable precipitation (`> 0.05 mm`) display pulsing cyan rings and wind direction vectors.

### 2. Switching Earth Views & Radar Controls (Top Bar)

* **Earth View:** Choose between `Regular View`, `NASA View`, `Google View (Hybrid)`, or `Google View (Roadmap)`.
* **Doppler Radar:** Toggle the live RainViewer radar mosaic on/off across the sphere.
* **Opacity Slider:** Blend radar reflectivity from `10%` to `100%` over the basemap.
* **24 Cities:** Show or hide global weather station badges.
* **Theme:** Switch between `Cyber Dark`, `Blacklight UV`, and `Neon Lime`.
* **Refresh Radar & Wx:** Manually force an immediate Open-Meteo + RainViewer refresh (auto-refreshes every 5 minutes).

### 3. Observer Location & DSP Controls (Second Bar)

* **Band:** Select a bandpass preset (`Wideband`, `Low Slow-Wave`, `Theta-Alpha`, `Alpha Focus`, `Beta Active`, or `Gamma High`).
* **Coupling / Hz:** Adjust inter-channel phase coupling and carrier rhythm frequency in real time.
* **Lat / Lon + Set Loc:** Change the observer coordinates (defaults to Vancouver, BC: `49.2827, -123.1207`) to update local weather, Sun/Moon altitude & azimuth, and satellite elevation angles.
* **Pause / Flush + Verify .mccos:** Pause live simulation or flush pending telemetry buffers and run an immediate CRC32 integrity check.

### 4. Right-Hand Telemetry Tabs

* **Global Weather (24):** Sortable table view of all 24 monitored cities with color-coded temperatures.
* **Gemini v3 (350w):** Select a model, optionally enable **JSON Schema** (Pydantic structured output), and click **Run 350w Brief**. A live word-count badge tracks the response length and saves each briefing to SQLite.
* **DSP Scope & PSD:** Live raw vs. zero-phase SOS filtered waveforms, Welch power spectral density histogram, and Kalman stability trend line.
* **12×12 PLV Matrix:** Real-time Hilbert Phase-Locking Value heatmap across the 12 core monitoring nodes.
* **Nodes & Satellites:** Live coordinates, RMS values, altitudes, and local elevation angles for all 12 nodes and 12 orbital vehicles.

---

## Output Files

When running, `main.py` creates a `telemetry_out/` directory automatically:

| Path | Description |
| :--- | :--- |
| `telemetry_out/telemetry_v6_1.db` | SQLite3 (WAL) database storing telemetry frames and AI briefings |
| `telemetry_out/stream.mccos` | Binary CRC32-verified v2 telemetry stream (70 bytes/frame) |
| `telemetry_out/telemetry_log.csv` | Human-readable CSV export of logged frames |
| `telemetry_out/events.jsonl` | Rotating JSONL operational event log |
| `telemetry_out/tile_cache/` | Cached `z=2` basemap tiles (NASA GIBS, Google, or OSM) |

---

## Data Attribution

* **Weather Data:** [Open-Meteo](https://open-meteo.com/) (CC BY 4.0)
* **Doppler Radar:** [RainViewer](https://www.rainviewer.com/)
* **NASA View Imagery:** NASA GIBS (`BlueMarble_ShadedRelief_Bathymetry` & `VIIRS_CityLights_2012`)
* **Google View Fallback:** © OpenStreetMap contributors (when no `GOOGLE_MAPS_API_KEY` is provided)
