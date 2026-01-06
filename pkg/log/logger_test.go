package log

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseLevel(t *testing.T) {
	tests := []struct {
		input    string
		expected Level
	}{
		{"DEBUG", LevelDebug},
		{"debug", LevelDebug},
		{"INFO", LevelInfo},
		{"info", LevelInfo},
		{"WARN", LevelWarn},
		{"warn", LevelWarn},
		{"WARNING", LevelWarn},
		{"ERROR", LevelError},
		{"error", LevelError},
		{"FATAL", LevelFatal},
		{"fatal", LevelFatal},
		{"OFF", LevelOff},
		{"off", LevelOff},
		{"NONE", LevelOff},
		{"invalid", LevelInfo}, // default
		{"", LevelInfo},        // default
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result := ParseLevel(tt.input)
			if result != tt.expected {
				t.Errorf("ParseLevel(%q) = %v, want %v", tt.input, result, tt.expected)
			}
		})
	}
}

func TestLevelString(t *testing.T) {
	tests := []struct {
		level    Level
		expected string
	}{
		{LevelDebug, "DEBUG"},
		{LevelInfo, "INFO"},
		{LevelWarn, "WARN"},
		{LevelError, "ERROR"},
		{LevelFatal, "FATAL"},
		{LevelOff, "OFF"},
		{Level(99), "UNKNOWN"},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			result := tt.level.String()
			if result != tt.expected {
				t.Errorf("Level(%d).String() = %q, want %q", tt.level, result, tt.expected)
			}
		})
	}
}

func TestLoggerLevelFiltering(t *testing.T) {
	var buf bytes.Buffer

	// Create a custom logger that writes to our buffer
	cfg := Config{
		Level:  LevelWarn,
		Output: OutputStdout,
		Format: FormatText,
	}
	logger := New(cfg)
	// Replace stdout writer with buffer for testing
	logger.writers = []io.Writer{&buf}

	// Debug and Info should be filtered out
	logger.Debug("debug message")
	logger.Info("info message")

	if buf.Len() > 0 {
		t.Errorf("Expected no output for Debug/Info when level is Warn, got: %s", buf.String())
	}

	// Warn and Error should pass through
	logger.Warn("warn message")
	if !strings.Contains(buf.String(), "WARN") {
		t.Errorf("Expected WARN in output, got: %s", buf.String())
	}

	buf.Reset()
	logger.Error("error message")
	if !strings.Contains(buf.String(), "ERROR") {
		t.Errorf("Expected ERROR in output, got: %s", buf.String())
	}
}

func TestLoggerTextFormat(t *testing.T) {
	var buf bytes.Buffer

	cfg := Config{
		Level:  LevelDebug,
		Output: OutputStdout,
		Format: FormatText,
	}
	logger := New(cfg)
	logger.writers = []io.Writer{&buf}

	logger.Info("test message")

	output := buf.String()
	if !strings.Contains(output, "[INFO]") {
		t.Errorf("Expected [INFO] in output, got: %s", output)
	}
	if !strings.Contains(output, "test message") {
		t.Errorf("Expected 'test message' in output, got: %s", output)
	}
}

func TestLoggerJSONFormat(t *testing.T) {
	var buf bytes.Buffer

	cfg := Config{
		Level:  LevelDebug,
		Output: OutputStdout,
		Format: FormatJSON,
	}
	logger := New(cfg)
	logger.writers = []io.Writer{&buf}

	logger.Info("test message")

	output := buf.String()
	if !strings.Contains(output, `"level":"INFO"`) {
		t.Errorf("Expected JSON level field, got: %s", output)
	}
	if !strings.Contains(output, `"msg":"test message"`) {
		t.Errorf("Expected JSON msg field, got: %s", output)
	}
}

func TestLoggerWithComponent(t *testing.T) {
	var buf bytes.Buffer

	cfg := Config{
		Level:  LevelDebug,
		Output: OutputStdout,
		Format: FormatText,
	}
	logger := New(cfg).WithComponent("TEST-COMPONENT")
	logger.writers = []io.Writer{&buf}

	logger.Info("test message")

	output := buf.String()
	if !strings.Contains(output, "[TEST-COMPONENT]") {
		t.Errorf("Expected component in output, got: %s", output)
	}
}

func TestLoggerWithFields(t *testing.T) {
	var buf bytes.Buffer

	cfg := Config{
		Level:  LevelDebug,
		Output: OutputStdout,
		Format: FormatText,
	}
	logger := New(cfg).With("key", "value")
	logger.writers = []io.Writer{&buf}

	logger.Info("test message")

	output := buf.String()
	if !strings.Contains(output, "key=value") {
		t.Errorf("Expected field in output, got: %s", output)
	}
}

func TestLoggerFileOutput(t *testing.T) {
	// Create temp directory
	tmpDir := t.TempDir()
	logFile := filepath.Join(tmpDir, "test.log")

	cfg := Config{
		Level:         LevelDebug,
		Output:        OutputFile,
		Format:        FormatText,
		FilePath:      logFile,
		MaxFileSizeMB: 1,
		MaxBackups:    2,
	}
	logger := New(cfg)
	defer logger.Close()

	logger.Info("test file output")

	// Check file was created and has content
	content, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("Failed to read log file: %v", err)
	}

	if !strings.Contains(string(content), "test file output") {
		t.Errorf("Expected log content in file, got: %s", string(content))
	}
}

func TestDefaultConfigs(t *testing.T) {
	// Test that default configs are valid
	configs := []struct {
		name string
		cfg  Config
	}{
		{"Default", DefaultConfig()},
		{"Local", LocalConfig()},
		{"Dev", DevConfig()},
		{"Stage", StageConfig()},
		{"Production", ProductionConfig()},
	}

	for _, tc := range configs {
		t.Run(tc.name, func(t *testing.T) {
			logger := New(tc.cfg)
			if logger == nil {
				t.Errorf("Failed to create logger with %s config", tc.name)
			}
		})
	}
}

func TestGlobalLogger(t *testing.T) {
	// Test global logger functions
	cfg := Config{
		Level:  LevelDebug,
		Output: OutputStdout,
		Format: FormatText,
	}
	Init(cfg)

	// Should not panic
	Debug("debug test")
	Info("info test")
	Warn("warn test")
	Error("error test")

	// Test level getter/setter
	SetLevel(LevelError)
	if GetLevel() != LevelError {
		t.Errorf("Expected level ERROR, got %v", GetLevel())
	}
}

func TestEscapeJSON(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{`hello`, `hello`},
		{`hello "world"`, `hello \"world\"`},
		{"line1\nline2", `line1\nline2`},
		{"tab\there", `tab\there`},
		{`back\slash`, `back\\slash`},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result := escapeJSON(tt.input)
			if result != tt.expected {
				t.Errorf("escapeJSON(%q) = %q, want %q", tt.input, result, tt.expected)
			}
		})
	}
}
