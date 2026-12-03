package timeline

import (
	"embed"
	"fmt"
	"html/template"
	"io"
	"sort"
	"strings"
	"time"
)

//go:embed templates/timeline.html.tmpl
var timelineTemplateFS embed.FS

const axisTickCount = 5

type timelineTemplateData struct {
	Events       []timelineTemplateEvent
	UntimedEvents []timelineTemplateEvent
	Ticks        []timelineAxisTick
}

type timelineTemplateEvent struct {
	Description  string
	ActionClass  string
	Tooltip      string
	LeftPercent  float64
	WidthPercent float64
}

type timelineAxisTick struct {
	Label    string
	Position float64
}

type timelineEventInterval struct {
	event *Event
	start time.Time
	end   time.Time
}

// RenderHTML writes the timeline as an HTML graph. Each event bar spans from
// its transaction root timestamp to the event timestamp.
func (tm *Timeline) RenderHTML(w io.Writer) error {
	if tm == nil {
		return fmt.Errorf("render timeline: nil timeline")
	}

	data := tm.templateData()
	tmpl, err := template.ParseFS(timelineTemplateFS, "templates/timeline.html.tmpl")
	if err != nil {
		return fmt.Errorf("parse timeline template: %w", err)
	}
	if err := tmpl.Execute(w, data); err != nil {
		return fmt.Errorf("render timeline template: %w", err)
	}
	return nil
}

func (tm *Timeline) templateData() timelineTemplateData {
	data := timelineTemplateData{
		Events:        make([]timelineTemplateEvent, 0, len(tm.events)),
		UntimedEvents: make([]timelineTemplateEvent, 0),
	}
	intervals := make([]timelineEventInterval, 0, len(tm.events))
	var minTime, maxTime time.Time

	addInterval := func(event *Event, start, end time.Time) {
		if end.IsZero() {
			data.UntimedEvents = append(data.UntimedEvents, newTimelineTemplateEvent(event))
			return
		}
		if start.IsZero() {
			start = end
		}
		if end.Before(start) {
			start, end = end, start
		}
		intervals = append(intervals, timelineEventInterval{event: event, start: start, end: end})
		if minTime.IsZero() || start.Before(minTime) {
			minTime = start
		}
		if maxTime.IsZero() || end.After(maxTime) {
			maxTime = end
		}
	}

	for idx := range tm.events {
		root := &tm.events[idx]
		for event := root; event != nil; event = event.Next {
			addInterval(event, root.Timestamp, event.Timestamp)
		}
	}

	sort.SliceStable(intervals, func(i, j int) bool {
		return intervals[i].end.Before(intervals[j].end)
	})
	if len(intervals) == 0 {
		return data
	}

	if minTime.Equal(maxTime) {
		minTime = minTime.Add(-time.Second)
		maxTime = maxTime.Add(time.Second)
	}
	timeRange := maxTime.Sub(minTime)

	for _, interval := range intervals {
		eventData := newTimelineTemplateEvent(interval.event)
		eventData.LeftPercent = timelinePercent(interval.start.Sub(minTime), timeRange)
		eventData.WidthPercent = timelinePercent(interval.end.Sub(interval.start), timeRange)
		data.Events = append(data.Events, eventData)
	}

	data.Ticks = make([]timelineAxisTick, axisTickCount)
	tickFormat := "15:04:05.000"
	if maxTime.Sub(minTime) >= 24*time.Hour {
		tickFormat = "2006-01-02 15:04"
	}
	for idx := range data.Ticks {
		position := float64(idx) * 100 / float64(axisTickCount-1)
		tickTime := minTime.Add(time.Duration(float64(timeRange) * float64(idx) / float64(axisTickCount-1)))
		data.Ticks[idx] = timelineAxisTick{
			Label:    tickTime.Format(tickFormat),
			Position: position,
		}
	}
	return data
}

func newTimelineTemplateEvent(event *Event) timelineTemplateEvent {
	label := event.label()
	timestamp := "time unavailable"
	if !event.Timestamp.IsZero() {
		timestamp = event.Timestamp.Format(time.RFC3339Nano)
	}
	return timelineTemplateEvent{
		Description: label,
		ActionClass: timelineActionClass(label),
		Tooltip:     label + " — " + timestamp,
	}
}

func timelinePercent(value, total time.Duration) float64 {
	if value <= 0 || total <= 0 {
		return 0
	}
	percent := float64(value) / float64(total) * 100
	if percent > 100 {
		return 100
	}
	return percent
}

func timelineActionClass(description string) string {
	operation := strings.ToUpper(description)
	switch {
	case strings.Contains(operation, "DELETE"):
		return "delete"
	case strings.Contains(operation, "INSERT"):
		return "insert"
	case strings.Contains(operation, "MODIFY"), strings.Contains(operation, "UPDATE"):
		return "modify"
	default:
		return "other"
	}
}
