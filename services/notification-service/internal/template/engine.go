package template

import (
	"bytes"
	"fmt"
	"sync"
	"text/template"
)

type templateKey struct {
	eventType string
	channel   string
	locale    string
	tenantID  string
}

type Engine struct {
	mu        sync.RWMutex
	templates map[templateKey]string
}

func New() *Engine {
	return &Engine{templates: make(map[templateKey]string)}
}

func (e *Engine) AddDefault(eventType, channel, locale, body string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.templates[templateKey{eventType, channel, locale, ""}] = body
}

func (e *Engine) AddTenant(eventType, channel, locale, tenantID, body string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.templates[templateKey{eventType, channel, locale, tenantID}] = body
}

// Render resolves: tenant+locale → tenant+en → system+locale → system+en
func (e *Engine) Render(eventType, channel, locale, tenantID string, data map[string]interface{}) (string, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	candidates := []templateKey{
		{eventType, channel, locale, tenantID},
		{eventType, channel, "en", tenantID},
		{eventType, channel, locale, ""},
		{eventType, channel, "en", ""},
	}

	for _, key := range candidates {
		if body, ok := e.templates[key]; ok {
			return render(body, data)
		}
	}
	return "", fmt.Errorf("no template found for %s/%s/%s", eventType, channel, locale)
}

func render(tmpl string, data map[string]interface{}) (string, error) {
	t, err := template.New("").Parse(tmpl)
	if err != nil {
		return "", fmt.Errorf("parse template: %w", err)
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("render template: %w", err)
	}
	return buf.String(), nil
}
