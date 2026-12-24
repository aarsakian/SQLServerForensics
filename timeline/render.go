package timeline

import (
	"embed"
	"fmt"
	"html/template"
	"io"
	"strings"
)

//go:embed templates/timeline.html.tmpl
var timelineTemplateFS embed.FS

type timelineTemplateData struct {
	TableEvents []timelineTableEvent
}

type timelineTableEvent struct {
	Timestamp   string
	Description string
	LinkedBy    string
	ActionClass string
}

// RenderHTML writes the timeline as an HTML event table.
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
		TableEvents: make([]timelineTableEvent, 0, len(tm.events)),
	}
	for eventIdx := range tm.events {
		root := &tm.events[eventIdx]
		for event := root; event != nil; event = event.Next {
			timestamp := "unknown time"
			if !event.Timestamp.IsZero() {
				timestamp = event.Timestamp.Format("2006-01-02 15:04:05")
			} else if event != root {
				timestamp = ""
			}
			description := event.label()
			data.TableEvents = append(data.TableEvents, timelineTableEvent{
				Timestamp:   timestamp,
				Description: description,
				LinkedBy:    event.LinkedBy,
				ActionClass: timelineActionClass(description),
			})
		}
	}
	return data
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
