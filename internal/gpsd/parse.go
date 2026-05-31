package gpsd

import (
	"encoding/json"
	"time"
)

// tpvReport mirrors the subset of the gpsd TPV (Time-Position-Velocity)
// object we care about. gpsd publishes many more fields; we deliberately
// ignore them to keep the parser stable across gpsd versions.
//
// Reference: https://gpsd.gitlab.io/gpsd/gpsd_json.html
type tpvReport struct {
	Class string  `json:"class"`
	Time  string  `json:"time,omitempty"`
	Mode  int     `json:"mode"`
	Lat   float64 `json:"lat,omitempty"`
	Lon   float64 `json:"lon,omitempty"`
	Alt   float64 `json:"altHAE,omitempty"`
	AltMS float64 `json:"altMSL,omitempty"`
	Speed float64 `json:"speed,omitempty"`
}

// parseTPV decodes one JSON-line payload from gpsd into a Fix. It returns
// (nil, false) for non-TPV objects (VERSION, DEVICES, SKY, etc.) so the
// reader loop can treat them as no-ops.
//
// now is injected so tests can pin ReceivedAt without sleeping.
func parseTPV(line []byte, now time.Time) (*Fix, bool) {
	var rep tpvReport
	if err := json.Unmarshal(line, &rep); err != nil {
		return nil, false
	}
	if rep.Class != "TPV" {
		return nil, false
	}
	fix := &Fix{
		Latitude:   rep.Lat,
		Longitude:  rep.Lon,
		Altitude:   pickAlt(rep.Alt, rep.AltMS),
		Speed:      rep.Speed,
		Mode:       rep.Mode,
		ReceivedAt: now,
	}
	if rep.Time != "" {
		if t, err := time.Parse(time.RFC3339Nano, rep.Time); err == nil {
			fix.Time = t.UTC()
		}
	}
	return fix, true
}

// pickAlt prefers ellipsoidal height (altHAE) if available, falling back
// to mean-sea-level (altMSL). We do not currently surface altitude to
// the detection record, but parsing it keeps the door open and helps
// when debugging a misbehaving receiver via logs.
func pickAlt(hae, msl float64) float64 {
	if hae != 0 {
		return hae
	}
	return msl
}
