package timeline

import (
	"embed"
	"fmt"
	"html/template"
	"io"
	"strings"
	"time"
)

//go:embed templates/timeline.html.tmpl
var timelineTemplateFS embed.FS

type timelineTemplateData struct {
	Events      []timelineTemplateEvent
	TableEvents []timelineTableEvent
	Ticks       []timelineAxisTick
}

type timelineTemplateEvent struct {
	Description     []string
	ActionClass     string
	Tooltip         string
	PositionPercent float64
}

type timelineTableEvent struct {
	Timestamp   string
	Description string
	LinkedBy    string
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

// RenderHTML writes the timeline as an HTML event table and graph.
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
		Events:      make([]timelineTemplateEvent, 0, len(tm.events)),
		TableEvents: make([]timelineTableEvent, 0, len(tm.events)),
	}
	points := make([]timelineEventInterval, 0, len(tm.events))

	for _, event := range tm.events {

		timestamp := "unknown time"
		if !event.Timestamp.IsZero() {
			timestamp = event.Timestamp.Format("2006-01-02 15:04:05")
		}
		data.TableEvents = append(data.TableEvents, timelineTableEvent{
			Timestamp:   timestamp,
			Description: event.label(),
			LinkedBy:    event.LinkedBy,
		})
		for child := event.Next; child != nil; child = child.Next {
			childTimestamp := "|-->"
			if child.Next == nil {
				childTimestamp = "\\-->"
			}
			childTimestamp = ""
			if !child.Timestamp.IsZero() {
				childTimestamp = child.Timestamp.Format("2006-01-02 15:04:05")
			}
			data.TableEvents = append(data.TableEvents, timelineTableEvent{
				Timestamp:   childTimestamp,
				Description: child.label(),
				LinkedBy:    child.LinkedBy,
			})
		}
	}

	for eventIdx := range tm.events {
		for event := &tm.events[eventIdx]; event != nil; event = event.Next {
			timestamp := "unknown time"
			if !event.Timestamp.IsZero() {
				timestamp = event.Timestamp.Format("2006-01-02 15:04:05")
			}
			data.TableEvents = append(data.TableEvents, timelineTableEvent{
				Timestamp:   timestamp,
				Description: event.label(),
				LinkedBy:    event.LinkedBy,
			})
		}
	}

	var minTime, maxTime time.Time

	addEvent := func(event *Event) {
		eventInterval := timelineEventInterval{
			event: event,
			start: event.Timestamp,
			end:   event.Timestamp,
		}
		if event.Timestamp.IsZero() {
			return
		}
		if event.CorrelatedRecord != nil && event.CorrelatedRecord.LogRecord != nil &&
			(event.CorrelatedRecord.LogRecord.Lop_Begin != nil || event.CorrelatedRecord.LogRecord.Lop_Begin_CKPT != nil) {
			eventInterval.start = event.Timestamp
		}
		for {
			if event.CorrelatedRecord != nil && event.CorrelatedRecord.LogRecord != nil &&
				(event.CorrelatedRecord.LogRecord.Lop_Commit != nil || event.CorrelatedRecord.LogRecord.Lop_End_CKPT != nil) {
				eventInterval.end = event.Timestamp
			}
			if event.Next == nil {
				break
			}
			event = event.Next
		}

		if minTime.IsZero() || eventInterval.start.Before(minTime) {
			minTime = eventInterval.start
		}
		if maxTime.IsZero() || eventInterval.end.After(maxTime) {
			maxTime = eventInterval.end
		}
		points = append(points, eventInterval)
	}

	for _, event := range tm.events {
		addEvent(&event)
	}

	if len(points) == 0 {
		return data
	}

	eventStart := minTime
	eventEnd := maxTime
	if minTime.Equal(maxTime) {
		minTime = minTime.Add(-time.Second)
		maxTime = maxTime.Add(time.Second)
	}
	timeRange := maxTime.Sub(minTime)

	for _, point := range points {
		eventData := newTimelineTemplateEvent(point.event)
		eventData.PositionPercent = timelinePercent(point.start.Sub(minTime), timeRange)
		data.Events = append(data.Events, eventData)
	}

	if eventStart.Equal(eventEnd) {
		data.Ticks = []timelineAxisTick{{
			Label:    "Event time: " + eventStart.Format(time.RFC3339Nano),
			Position: 50,
		}}
	} else {
		data.Ticks = []timelineAxisTick{
			{Label: "Start: " + eventStart.Format(time.RFC3339Nano), Position: 0},
			{Label: "End: " + eventEnd.Format(time.RFC3339Nano), Position: 100},
		}
	}
	return data
}

func newTimelineTemplateEvent(event *Event) timelineTemplateEvent {
	labels := event.getTransactionInfo()
	timestamp := "time unavailable"
	if !event.Timestamp.IsZero() {
		timestamp = event.Timestamp.Format(time.RFC3339Nano)
	}
	return timelineTemplateEvent{
		Description: labels,
		ActionClass: timelineActionClass(strings.Join(labels, " ")),
		Tooltip:     labels[0] + " — " + timestamp,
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
