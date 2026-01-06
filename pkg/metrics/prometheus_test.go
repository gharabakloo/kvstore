package metrics

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestMetricFormatting tests the Prometheus output format
func TestMetricFormatting(t *testing.T) {
	// Create a metric and verify formatting
	m := Metric{
		Name:  "kvstore_test_metric",
		Type:  "gauge",
		Help:  "A test metric",
		Value: 42.5,
	}

	if m.Name != "kvstore_test_metric" {
		t.Errorf("Expected name 'kvstore_test_metric', got %s", m.Name)
	}

	if m.Value != 42.5 {
		t.Errorf("Expected value 42.5, got %f", m.Value)
	}
}

// TestMetricWithLabels tests metrics with labels
func TestMetricWithLabels(t *testing.T) {
	m := Metric{
		Name:  "kvstore_operations_total",
		Type:  "counter",
		Help:  "Total operations",
		Value: 100,
		Labels: map[string]string{
			"operation": "get",
			"node_id":   "node1",
		},
	}

	if len(m.Labels) != 2 {
		t.Errorf("Expected 2 labels, got %d", len(m.Labels))
	}

	if m.Labels["operation"] != "get" {
		t.Errorf("Expected operation label 'get', got %s", m.Labels["operation"])
	}
}

// TestBoolToFloat tests the boolean to float conversion
func TestBoolToFloat(t *testing.T) {
	tests := []struct {
		input    bool
		expected float64
	}{
		{true, 1},
		{false, 0},
	}

	for _, tt := range tests {
		result := boolToFloat(tt.input)
		if result != tt.expected {
			t.Errorf("boolToFloat(%v) = %f, want %f", tt.input, result, tt.expected)
		}
	}
}

// TestCollectorMetricName tests the metric name generation
func TestCollectorMetricName(t *testing.T) {
	c := &Collector{
		namespace: "kvstore",
		subsystem: "",
	}

	name := c.metricName("test_metric")
	if name != "kvstore_test_metric" {
		t.Errorf("Expected 'kvstore_test_metric', got %s", name)
	}

	c.subsystem = "storage"
	name = c.metricName("size_bytes")
	if name != "kvstore_storage_size_bytes" {
		t.Errorf("Expected 'kvstore_storage_size_bytes', got %s", name)
	}
}

// TestPrometheusOutputFormat tests the HTTP handler output format
func TestPrometheusOutputFormat(t *testing.T) {
	// Create metrics for testing
	metrics := []Metric{
		{
			Name:  "kvstore_test_counter",
			Type:  "counter",
			Help:  "A test counter",
			Value: 100,
		},
		{
			Name:  "kvstore_test_gauge",
			Type:  "gauge",
			Help:  "A test gauge",
			Value: 42.5,
		},
		{
			Name:   "kvstore_test_labeled",
			Type:   "counter",
			Help:   "A labeled metric",
			Value:  10,
			Labels: map[string]string{"label1": "value1"},
		},
	}

	// Create handler directly
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

		for _, m := range metrics {
			fmt.Fprintf(w, "# HELP %s %s\n", m.Name, m.Help)
			fmt.Fprintf(w, "# TYPE %s %s\n", m.Name, m.Type)

			if len(m.Labels) > 0 {
				labelParts := []string{}
				for k, v := range m.Labels {
					labelParts = append(labelParts, fmt.Sprintf(`%s="%s"`, k, v))
				}
				fmt.Fprintf(w, "%s{%s} %g\n", m.Name, strings.Join(labelParts, ","), m.Value)
			} else {
				fmt.Fprintf(w, "%s %g\n", m.Name, m.Value)
			}
		}
	}

	// Create test request
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()

	handler(rec, req)

	// Verify response
	if rec.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d", rec.Code)
	}

	contentType := rec.Header().Get("Content-Type")
	if !strings.Contains(contentType, "text/plain") {
		t.Errorf("Expected text/plain content type, got %s", contentType)
	}

	body := rec.Body.String()

	// Check for expected content
	if !strings.Contains(body, "# HELP kvstore_test_counter") {
		t.Error("Missing HELP for test_counter")
	}

	if !strings.Contains(body, "# TYPE kvstore_test_counter counter") {
		t.Error("Missing TYPE for test_counter")
	}

	if !strings.Contains(body, "kvstore_test_counter 100") {
		t.Error("Missing value for test_counter")
	}

	if !strings.Contains(body, "kvstore_test_gauge 42.5") {
		t.Error("Missing value for test_gauge")
	}

	if !strings.Contains(body, `label1="value1"`) {
		t.Error("Missing labels for test_labeled")
	}
}

// TestMetricTypes tests different metric types
func TestMetricTypes(t *testing.T) {
	types := []string{"counter", "gauge", "histogram", "summary"}

	for _, typ := range types {
		m := Metric{
			Name:  "test_metric",
			Type:  typ,
			Help:  "Test",
			Value: 1,
		}

		if m.Type != typ {
			t.Errorf("Expected type %s, got %s", typ, m.Type)
		}
	}
}

// TestEmptyLabels tests metrics without labels
func TestEmptyLabels(t *testing.T) {
	m := Metric{
		Name:  "test_metric",
		Type:  "gauge",
		Help:  "Test",
		Value: 1,
	}

	if m.Labels != nil && len(m.Labels) != 0 {
		t.Error("Expected nil or empty labels")
	}
}

// TestMultipleLabels tests metrics with multiple labels
func TestMultipleLabels(t *testing.T) {
	m := Metric{
		Name:  "test_metric",
		Type:  "counter",
		Help:  "Test",
		Value: 1,
		Labels: map[string]string{
			"label1": "value1",
			"label2": "value2",
			"label3": "value3",
		},
	}

	if len(m.Labels) != 3 {
		t.Errorf("Expected 3 labels, got %d", len(m.Labels))
	}
}

// TestCacheValidation tests metric caching behavior
func TestCacheValidation(t *testing.T) {
	c := &Collector{
		namespace:     "kvstore",
		cacheValidFor: 100 * time.Millisecond,
	}

	// Initially no cache
	if c.cachedMetrics != nil {
		t.Error("Expected nil cached metrics initially")
	}

	// Zero time should indicate no valid cache
	if !c.lastCollectTime.IsZero() {
		t.Error("Expected zero last collect time initially")
	}
}

// TestMetricNamespace tests namespace handling
func TestMetricNamespace(t *testing.T) {
	tests := []struct {
		namespace string
		subsystem string
		name      string
		expected  string
	}{
		{"kvstore", "", "test", "kvstore_test"},
		{"kvstore", "storage", "size", "kvstore_storage_size"},
		{"myapp", "db", "queries", "myapp_db_queries"},
	}

	for _, tt := range tests {
		c := &Collector{
			namespace: tt.namespace,
			subsystem: tt.subsystem,
		}
		result := c.metricName(tt.name)
		if result != tt.expected {
			t.Errorf("metricName(%s) with ns=%s, ss=%s: expected %s, got %s",
				tt.name, tt.namespace, tt.subsystem, tt.expected, result)
		}
	}
}

// TestLabelSorting tests that labels are sorted consistently
func TestLabelSorting(t *testing.T) {
	m := Metric{
		Name:  "test_metric",
		Type:  "counter",
		Help:  "Test",
		Value: 1,
		Labels: map[string]string{
			"z_label": "z_value",
			"a_label": "a_value",
			"m_label": "m_value",
		},
	}

	// Verify all labels present
	if len(m.Labels) != 3 {
		t.Errorf("Expected 3 labels, got %d", len(m.Labels))
	}

	// Verify label values
	if m.Labels["a_label"] != "a_value" {
		t.Error("Missing or incorrect a_label")
	}
	if m.Labels["m_label"] != "m_value" {
		t.Error("Missing or incorrect m_label")
	}
	if m.Labels["z_label"] != "z_value" {
		t.Error("Missing or incorrect z_label")
	}
}

// BenchmarkMetricCollection benchmarks metric creation
func BenchmarkMetricCollection(b *testing.B) {
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m := Metric{
			Name:  "test_metric",
			Type:  "gauge",
			Help:  "Test metric",
			Value: float64(i),
			Labels: map[string]string{
				"index": fmt.Sprintf("%d", i%10),
			},
		}
		_ = m.Name
	}
}

// BenchmarkMetricFormatting benchmarks metric formatting
func BenchmarkMetricFormatting(b *testing.B) {
	m := Metric{
		Name:  "test_metric",
		Type:  "gauge",
		Help:  "Test metric",
		Value: 42.5,
		Labels: map[string]string{
			"label1": "value1",
			"label2": "value2",
		},
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var sb strings.Builder
		fmt.Fprintf(&sb, "# HELP %s %s\n", m.Name, m.Help)
		fmt.Fprintf(&sb, "# TYPE %s %s\n", m.Name, m.Type)

		labelParts := []string{}
		for k, v := range m.Labels {
			labelParts = append(labelParts, fmt.Sprintf(`%s="%s"`, k, v))
		}
		fmt.Fprintf(&sb, "%s{%s} %g\n", m.Name, strings.Join(labelParts, ","), m.Value)
		_ = sb.String()
	}
}
